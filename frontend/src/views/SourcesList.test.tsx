import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../test/rtl";
import { useEffect, useState } from "react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { CodeRepoSummary } from "../api";
import type { LegalHoldList } from "../api/legalHolds";
import { ConfirmViewport } from "../components/ConfirmDialog";
import { toast, toastError } from "../components/Toast";
import { ApiError } from "../lib/errors";
import { listTimeTitle } from "../lib/format";
import {
  copyCountsLine,
  NO_CONTROLS_REASON,
  REMOVAL_WORDS,
  silentLine,
  type KnowledgeSource,
  type KnowledgeSourceList,
} from "../lib/knowledgeSources";
import { arriveAt } from "../lib/place";
import { useStore } from "../lib/state";
import { MAIN, openRailItem } from "../layout/Sidebar";
import { entry } from "../test/libraryCollections";
import { must } from "../test/must";
import { SourcesList } from "./SourcesList";

// A failed read of the document sources shows the error, its request id and a Retry that
// reads them again; a reader who cannot manage the sources gets no section at all.

const sources = vi.hoisted(() => ({
  addKnowledgeSource: vi.fn(),
  inspectKnowledgeSource: vi.fn(),
  excludeFromSource: vi.fn(),
  listKnowledgeSources: vi.fn(),
  updateKnowledgeSource: vi.fn(),
  checkKnowledgeSource: vi.fn(),
  syncKnowledgeSourceNow: vi.fn(),
  pauseSource: vi.fn(),
  previewWorkerSource: vi.fn(),
  registerWorkerSource: vi.fn(),
  previewAssignment: vi.fn(),
  assignSource: vi.fn(),
  removeKnowledgeSource: vi.fn(),
  setSourceRetention: vi.fn(),
  setSourceRules: vi.fn(),
  knowledgeSourceHeld: vi.fn(),
  // Unanswered, as on a deployment with no source worker: the Worker accounts entry is hidden.
  listWorkerAccounts: vi.fn(),
  workerCapabilities: vi.fn(),
}));
vi.mock("../api/knowledgeSources", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/knowledgeSources")>()),
  ...sources,
}));
const grants = vi.hoisted(() => ({ listGrants: vi.fn() }));
vi.mock("../api", async (importOriginal) => ({ ...(await importOriginal<typeof import("../api")>()), ...grants }));
// No hold is read unless a case says so: this release places none.
const holds = vi.hoisted(() => ({
  listLegalHolds: vi.fn(
    async (): Promise<LegalHoldList> => ({ holds: [], next_cursor: null, partial: false, placement: "not_in_release" }),
  ),
}));
vi.mock("../api/legalHolds", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/legalHolds")>()),
  ...holds,
}));
// No repository is offered to describe unless a case lists one.
const repos = vi.hoisted(() => ({ sharedCodeRepos: vi.fn(async (): Promise<CodeRepoSummary[]> => []) }));
vi.mock("../lib/sharedReads", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../lib/sharedReads")>()),
  ...repos,
}));
vi.mock("../components/Toast", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../components/Toast")>()),
  toast: vi.fn(),
  toastError: vi.fn(),
}));

const LISTED: KnowledgeSourceList = {
  enabled: true,
  sources: [
    {
      name: "design-docs",
      kind: "gdrive",
      credential_mode: "shared",
      access: "namespace",
      config: { folder_ids: ["1AbCdEfGhIjKlMnOp"] },
      created_by: "alice",
      created_at: "2026-01-01T00:00:00Z",
      sync: {
        requested_at: "",
        last_synced_at: "2026-01-01T00:10:00Z",
        status: "ok",
        documents_seen: 4,
        changed: 4,
        removed: 0,
        unconverted: 0,
        unconverted_reasons: {},
        skipped: 0,
        error: "",
      },
    },
  ],
};

const failure = () =>
  new ApiError({
    status: 503,
    code: "BACKEND_UNAVAILABLE",
    message: "the store did not answer",
    requestId: "req-7f3a",
  });

const place = { label: "acme/docs", noun: "repository" } as const;

function connectedSource(name: string, owner?: string): KnowledgeSource {
  return {
    ...LISTED.sources[0]!,
    name,
    credential_mode: "connected",
    // The server stores every connected source as mirrored.
    access: "mirrored",
    owner_subject: owner,
    owned_by_caller: owner === "alice",
    // The server answers a connected source's items only to its verified owner.
    items: owner === "alice" ? [{ type: "folder", id: "own-folder" }] : [],
  };
}

function writer() {
  useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["writer"] } });
}

/** A source worker's registration, as a server that pauses it lists it to any reader. */
const REGISTERED: KnowledgeSource = {
  ...LISTED.sources[0]!,
  name: "wiki",
  kind: "mcp",
  credential_mode: "worker",
  access: "mirrored",
  paused: false,
  worker: { mode: "selected_refresh", interval_seconds: 900, resource_count: 2 },
  sync: { ...LISTED.sources[0]!.sync, status: "", last_synced_at: "" },
};

/** A source assigned to a worker subject by a subject that is not the caller. */
const ASSIGNED_NOTES: KnowledgeSource = {
  ...LISTED.sources[0]!,
  name: "notes",
  kind: "mcp",
  credential_mode: "worker",
  items: [{ id: "page-1" }],
  worker_subject: "sa:fleet:scout",
  managed_by: "sa:host-control",
  paused: false,
};

/** A source the caller assigned, as the list answers it and as inspect answers that caller. */
const MY_NOTES: KnowledgeSource = { ...ASSIGNED_NOTES, managed_by: "alice", reader: "wiki_pages", max_documents: 500 };
const ASSIGNED_HANDBOOK: KnowledgeSource = { ...ASSIGNED_NOTES, name: "handbook" };
const MY_NOTES_DETAIL = {
  ...MY_NOTES,
  assignment: {
    ref: "conn-7",
    generation: 3,
    profile_digest: "ab".repeat(32),
    selection: "selected",
    changed_since: false,
  },
  documents: [],
};
const NOTES_PREVIEW = {
  name: "notes",
  source_id: "0b9d7c1e-5a55-4a0e-9a53-6f0f4d1f3c11",
  created: false,
  changed: true,
  access_rule: { reader_policy: "collection_wide", stores_copy: true, later_matches: false },
  stores_copy: true,
  includes_later_matches: false,
  item_count: 2,
};

describe("SourcesList", () => {
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    repos.sharedCodeRepos.mockReset();
    useStore.setState({ whoami: null, sessionExpired: false });
    history.replaceState(null, "", "/");
  });

  it("shows a failed read's error and request id, and Retry reads the sources again", async () => {
    sources.listKnowledgeSources.mockRejectedValueOnce(failure()).mockResolvedValueOnce(LISTED);
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const alert = await screen.findByRole("alert");
    expect(within(alert).getByText("Couldn't load document sources")).toBeInTheDocument();
    expect(alert).toHaveTextContent("the store did not answer");
    expect(within(alert).getByText("req-7f3a")).toBeInTheDocument();
    await userEvent.click(within(alert).getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("button", { name: "design-docs" })).toBeInTheDocument();
    expect(screen.queryByRole("alert")).toBeNull();
    expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2);
  });

  it("shows a crawl source's withheld sync state as not available, with only Retire to use", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [{ ...LISTED.sources[0]!, credential_mode: "crawl", access: "mirrored", items: [] }],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    expect(await screen.findByText("Sync state is not available to you")).toBeVisible();
    await userEvent.click(screen.getByRole("button", { name: "Actions for design-docs" }));
    const menu = await screen.findByRole("menu", { name: "Actions for design-docs" });
    expect(
      within(menu)
        .getAllByRole("menuitem")
        .map((item) => item.textContent),
    ).toEqual(["Held values…", "Privacy and retention…", "Retire"]);
  });

  it("shows a reader no section when the read fails", async () => {
    sources.listKnowledgeSources.mockRejectedValue(failure());
    const panel = document.createElement("div");
    document.body.append(panel);
    render(
      <SourcesList org="acme" namespace="docs" place={place} manageable={false} section="Sources" panel={panel} />,
    );
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalled());
    await act(async () => {
      await sources.listKnowledgeSources.mock.results[0]?.value.catch(() => {});
    });
    expect(screen.queryByRole("button", { name: /^Sources/ })).toBeNull();
    expect(screen.queryByRole("alert")).toBeNull();
    panel.remove();
  });

  it("shows an admin the section, whose panel holds the error and Retry", async () => {
    sources.listKnowledgeSources.mockRejectedValueOnce(failure()).mockResolvedValueOnce(LISTED);
    const panel = document.createElement("div");
    document.body.append(panel);
    render(<SourcesList org="acme" namespace="docs" place={place} manageable section="Sources" panel={panel} />);
    await userEvent.click(await screen.findByRole("button", { name: /^Sources/ }));
    const alert = await screen.findByRole("alert");
    expect(within(alert).getByText("req-7f3a")).toBeInTheDocument();
    await userEvent.click(within(alert).getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("button", { name: "design-docs" })).toBeInTheDocument();
    panel.remove();
  });

  it("offers Push notifications on a shared source its namespace reads", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [{ ...LISTED.sources[0]!, items: [{ type: "folder", id: "f1" }] }],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for design-docs" }));
    const menu = await screen.findByRole("menu", { name: "Actions for design-docs" });
    expect(within(menu).getByRole("menuitem", { name: "Push notifications" })).toBeInTheDocument();
  });

  it("opens a held source's legal holds from its row menu, its badge taking no tab stop", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [{ ...LISTED.sources[0]!, on_hold: true, hold_ids: ["H-9", "H-7"] }],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const badge = await screen.findByRole("link", { name: "On legal holds H-7 and H-9, open H-7" });
    expect(badge).toHaveAttribute("tabindex", "-1");
    await userEvent.click(screen.getByRole("button", { name: "Actions for design-docs" }));
    const menu = await screen.findByRole("menu", { name: "Actions for design-docs" });
    expect(within(menu).getByRole("menuitem", { name: "Open legal hold H-7" })).toBeInTheDocument();
    await userEvent.click(within(menu).getByRole("menuitem", { name: "Open legal hold H-9" }));
    const query = new URLSearchParams(window.location.search);
    expect([query.get("hold"), query.get("hold_ns")]).toEqual(["H-9", "docs"]);
  });

  it("names a held source's hold facts in its badge's tooltip, from one read of the holds", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [{ ...LISTED.sources[0]!, on_hold: true, hold_ids: ["H-7"] }],
    });
    holds.listLegalHolds.mockResolvedValue({
      holds: [
        {
          hold_id: "H-7",
          namespace: "docs",
          state: "active",
          reason: "Matter 2026-14",
          targets: [],
          placed_by: "human:ana@acme.com",
          placed_at: "2025-12-03 10:00:00",
          updated_by: "human:ana@acme.com",
          updated_at: "2025-12-03 10:00:00",
          released_by: "",
          released_at: null,
          coverage: [],
          documents: 1,
        },
      ],
      next_cursor: null,
      partial: false,
      placement: "not_in_release",
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const badge = await screen.findByRole("link", { name: "On legal hold H-7, open the hold" });
    await waitFor(() => expect(holds.listLegalHolds).toHaveBeenCalledTimes(1));
    expect(holds.listLegalHolds).toHaveBeenCalledWith(
      { org: "acme", namespace: "docs" },
      { namespaces: ["docs"], limit: 200 },
      expect.anything(),
    );
    await userEvent.hover(badge);
    expect(await screen.findByRole("tooltip")).toHaveTextContent(
      "On legal hold H-7 since Dec 3, 2025, placed by ana@acme.com · Matter 2026-14",
    );
  });

  it("lets a writer add a source through their own connected account", async () => {
    writer();
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    expect(await screen.findByRole("button", { name: "Add a source" })).toBeEnabled();
    expect(screen.getByRole("button", { name: "Refresh sources" })).toBeEnabled();
  });

  it("keeps an open Add dialog's draft when the session ends, and starts nothing new", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue(LISTED);
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Add a source" }));
    const name = await screen.findByLabelText(/^Name \(2-32/);
    await userEvent.type(name, "team-notes");
    act(() => useStore.setState({ sessionExpired: true }));
    expect(screen.getByLabelText(/^Name \(2-32/)).toHaveValue("team-notes");
    expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(1);
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(await screen.findByRole("button", { name: "Add a source" })).toBeDisabled();
    // The file's first draw of the add dialog, then ten typed keys, each a redraw of it.
  }, 15_000);

  it("reads the list again for a reader who signs in after the session ended", async () => {
    sources.listKnowledgeSources
      .mockRejectedValueOnce(new ApiError({ status: 401, code: "UNAUTHENTICATED", message: "session ended" }))
      .mockResolvedValueOnce(LISTED);
    const panel = document.createElement("div");
    document.body.append(panel);
    render(
      <SourcesList org="acme" namespace="docs" place={place} manageable={false} section="Sources" panel={panel} />,
    );
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(1));
    act(() => useStore.setState({ sessionExpired: true }));
    expect(screen.queryByRole("button", { name: /^Sources/ })).toBeNull();
    act(() => useStore.setState({ sessionExpired: false }));
    expect(await screen.findByRole("button", { name: /^Sources/ })).toBeInTheDocument();
    expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2);
    panel.remove();
  });

  it("shows the read after sign-in as busy, and no read while the session is ended", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    let finish!: (value: typeof LISTED) => void;
    sources.listKnowledgeSources
      .mockResolvedValueOnce(LISTED)
      .mockReturnValueOnce(new Promise<typeof LISTED>(() => {}))
      .mockReturnValueOnce(
        new Promise((resolve) => {
          finish = resolve;
        }),
      );
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    expect(await screen.findByText("design-docs")).toBeInTheDocument();
    const refresh = screen.getByRole("button", { name: "Refresh sources" });
    await userEvent.click(refresh);
    await waitFor(() => expect(refresh).toHaveAttribute("aria-busy", "true"));
    // The session ends during the read: it is cut short and nothing reads as busy.
    act(() => useStore.setState({ sessionExpired: true }));
    await waitFor(() => expect(refresh).not.toHaveAttribute("aria-busy", "true"));
    act(() => useStore.setState({ sessionExpired: false }));
    await waitFor(() => expect(refresh).toHaveAttribute("aria-busy", "true"));
    await act(async () => finish(LISTED));
    await waitFor(() => expect(refresh).not.toHaveAttribute("aria-busy", "true"));
    expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(3);
  });

  it("keeps the list it showed when a re-read answers 401", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources
      .mockResolvedValueOnce(LISTED)
      .mockRejectedValueOnce(new ApiError({ status: 401, code: "UNAUTHENTICATED", message: "session ended" }));
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    expect(await screen.findByText("design-docs")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Refresh sources" }));
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
    await waitFor(() => expect(screen.getByRole("button", { name: "Refresh sources" })).toBeEnabled());
    expect(screen.getByText("design-docs")).toBeInTheDocument();
    expect(screen.queryByText(/Join the repository/)).not.toBeInTheDocument();
  });

  it("moves the focus to the connection note each time Manage connection is picked", async () => {
    writer();
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [{ ...connectedSource("own-pages", "alice"), kind: "notion" }],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    for (let pick = 0; pick < 2; pick++) {
      await userEvent.click(await screen.findByRole("button", { name: "Actions for own-pages" }));
      const menu = await screen.findByRole("menu", { name: "Actions for own-pages" });
      await userEvent.click(within(menu).getByRole("menuitem", { name: "Manage connection" }));
      await waitFor(() => expect(screen.getByRole("link", { name: /Manage your connection/ })).toHaveFocus());
    }
  });

  it("says to sign in again on Edit items while the session has ended", async () => {
    writer();
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [connectedSource("own-files", "alice")] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    await screen.findByRole("button", { name: "Actions for own-files" });
    act(() => useStore.setState({ sessionExpired: true }));
    await userEvent.click(screen.getByRole("button", { name: "Actions for own-files" }));
    const menu = await screen.findByRole("menu", { name: "Actions for own-files" });
    expect(within(menu).getByRole("menuitem", { name: "Edit items" })).toHaveAttribute("aria-disabled", "true");
    expect(within(menu).getByText("Sign in again to edit items.")).toBeInTheDocument();
    // The other actions say why too, and stay focusable.
    expect(within(menu).getByRole("menuitem", { name: "Check" })).toHaveAttribute("aria-disabled", "true");
    expect(within(menu).getByText("Sign in again to use this.")).toBeInTheDocument();
  });

  it.each([
    // A mirrored source's held values open from its menu: its list answers no count.
    ["a shared source its namespace does not read", { access: "mirrored" }, ["Held values…"]],
    ["a source of a mode this build does not know", { credential_mode: "delegated" }, []],
  ])("offers only Retire to use on %s", async (_name, change, held) => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [{ ...LISTED.sources[0]!, ...change, items: [{ type: "folder", id: "f1" }] }],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for design-docs" }));
    const menu = await screen.findByRole("menu", { name: "Actions for design-docs" });
    expect(
      within(menu)
        .getAllByRole("menuitem")
        .map((item) => item.textContent),
    ).toEqual([...held, "Privacy and retention…", "Retire"]);
    // Its copies live elsewhere: the item stays focusable and says why it takes no retention.
    expect(within(menu).getByRole("menuitem", { name: "Privacy and retention…" })).toHaveAttribute(
      "aria-disabled",
      "true",
    );
    expect(within(menu).getByText(NO_CONTROLS_REASON)).toBeInTheDocument();
  });

  it.each([
    ["a worker connection", { credential_mode: "worker", kind: "mcp" }],
    ["a shared row carrying the worker kind", { kind: "mcp" }],
  ])("offers an administrator only Retire to use on %s that carries no paused field", async (_name, change) => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [{ ...LISTED.sources[0]!, ...change }],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    // A server that answers no `paused` serves no pause and no refresh: removal is left.
    await userEvent.click(await screen.findByRole("button", { name: "Actions for design-docs" }));
    const menu = await screen.findByRole("menu", { name: "Actions for design-docs" });
    expect(
      within(menu)
        .getAllByRole("menuitem")
        .map((item) => item.textContent),
    ).toEqual(["Privacy and retention…", "Retire"]);
    expect(screen.getByText("Sync state is not shown for worker sources")).toBeInTheDocument();
  });

  it.each([
    ["a writer who does not own it", ["writer"], false],
    ["a reader", ["viewer"], false],
    // The server asks the owner for the writer role too.
    ["its owner without the writer role", ["viewer"], true],
  ])("offers %s no action on a registered worker source", async (_name, roles, owned) => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [{ ...REGISTERED, owned_by_caller: owned }],
    });
    render(
      <SourcesList
        org="acme"
        namespace="docs"
        place={place}
        manageable={false}
        connectedManageable={roles.includes("writer")}
      />,
    );
    expect(await screen.findByRole("button", { name: "wiki" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Actions for wiki" })).not.toBeInTheDocument();
  });

  // Fails when the menu offers the owner an item the server refuses, when a pause does not
  // send the flag, or when the row keeps its state from before the action.
  it("the owner pauses a registered source from its row, and the list is read again", async () => {
    writer();
    const owned = { ...REGISTERED, owned_by_caller: true };
    sources.listKnowledgeSources
      .mockResolvedValueOnce({ enabled: true, sources: [owned] })
      .mockResolvedValue({ enabled: true, sources: [{ ...owned, paused: true }] });
    sources.pauseSource.mockResolvedValue({ name: "wiki", copies: "kept" });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for wiki" }));
    const menu = await screen.findByRole("menu", { name: "Actions for wiki" });
    expect(
      within(menu)
        .getAllByRole("menuitem")
        .map((item) => item.textContent),
    ).toEqual(["Pause", "Sync now", "Retire"]);
    await userEvent.click(within(menu).getByRole("menuitem", { name: "Pause" }));
    const dialog = await screen.findByRole("dialog", { name: "Pause wiki?" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Pause" }));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        "Paused wiki. Stored copies are kept. They are not served while it is paused.",
        "ok",
      ),
    );
    expect(sources.pauseSource).toHaveBeenCalledWith({ org: "acme", namespace: "docs" }, "wiki", true);
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
    // The row read again is paused: its menu offers the way back.
    await userEvent.click(await screen.findByRole("button", { name: "Actions for wiki" }));
    const paused = await screen.findByRole("menu", { name: "Actions for wiki" });
    await userEvent.click(within(paused).getByRole("menuitem", { name: "Resume" }));
    expect(await screen.findByRole("dialog", { name: "Resume wiki?" })).toBeInTheDocument();
  });

  // Fails when the owner's row offers no way to what the server behind its account
  // supports, when the panel asks about another account than the entry's, or when a row
  // the server names no connection on, or an assigned source, offers it.
  it("the panel opens from the account and from the source", async () => {
    writer();
    const ids = {
      worker_id: "5f0c2f0a-3d0e-4b57-8a37-2b6f0d1c9e42",
      profile_digest: "ab".repeat(32),
      connection_id: "9a1b2c3d-4e5f-4a6b-8c7d-0e1f2a3b4c5d",
    };
    const owned = { ...REGISTERED, owned_by_caller: true, worker: { ...REGISTERED.worker!, ...ids } };
    // As the server answers a namespace administrator who is not the owner: no connection.
    const others = {
      ...owned,
      name: "handbook",
      owned_by_caller: false,
      worker: { ...owned.worker, connection_id: null },
    };
    // An assigned source the caller manages: its menu holds actions, and no account of theirs.
    const assigned = { ...MY_NOTES, worker: { ...REGISTERED.worker!, ...ids } };
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [owned, others, assigned] });
    sources.workerCapabilities.mockResolvedValue({ status: "denied" });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable connectedManageable />);
    const labels = async (name: string) => {
      await userEvent.click(await screen.findByRole("button", { name: `Actions for ${name}` }));
      const menu = await screen.findByRole("menu", { name: `Actions for ${name}` });
      const found = within(menu)
        .getAllByRole("menuitem")
        .map((item) => item.textContent);
      await userEvent.keyboard("{Escape}");
      await waitFor(() => expect(screen.queryByRole("menu")).toBeNull());
      return found;
    };
    expect(await labels("handbook")).not.toContain("What this server supports");
    expect(await labels("notes")).not.toContain("What this server supports");
    expect(sources.workerCapabilities).not.toHaveBeenCalled();
    await userEvent.click(await screen.findByRole("button", { name: "Actions for wiki" }));
    const menu = await screen.findByRole("menu", { name: "Actions for wiki" });
    expect(
      within(menu)
        .getAllByRole("menuitem")
        .map((item) => item.textContent),
    ).toEqual(["Pause", "Sync now", "What this server supports", "Held values…", "Privacy and retention…", "Retire"]);
    await userEvent.click(within(menu).getByRole("menuitem", { name: "What this server supports" }));
    const panel = await screen.findByRole("dialog", { name: "What this server supports" });
    expect(await within(panel).findByText("Not available for this account")).toBeInTheDocument();
    expect(sources.workerCapabilities).toHaveBeenCalledTimes(1);
    expect(sources.workerCapabilities).toHaveBeenCalledWith(
      "acme",
      "docs",
      { workerId: ids.worker_id, profileDigest: ids.profile_digest, connectionId: ids.connection_id },
      expect.anything(),
    );
  });

  // Fails when an ended session leaves the item usable: its read would be refused.
  it("an ended session keeps the item listed with its reason", async () => {
    writer();
    const ids = {
      worker_id: "5f0c2f0a-3d0e-4b57-8a37-2b6f0d1c9e42",
      profile_digest: "ab".repeat(32),
      connection_id: "9a1b2c3d-4e5f-4a6b-8c7d-0e1f2a3b4c5d",
    };
    const owned = { ...REGISTERED, owned_by_caller: true, worker: { ...REGISTERED.worker!, ...ids } };
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [owned] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    await screen.findByRole("button", { name: "Actions for wiki" });
    act(() => useStore.setState({ sessionExpired: true }));
    await userEvent.click(screen.getByRole("button", { name: "Actions for wiki" }));
    const menu = await screen.findByRole("menu", { name: "Actions for wiki" });
    const item = within(menu).getByRole("menuitem", { name: "What this server supports" });
    expect(item).toHaveAttribute("aria-disabled", "true");
    await userEvent.click(item);
    expect(screen.queryByRole("dialog", { name: "What this server supports" })).toBeNull();
    expect(sources.workerCapabilities).not.toHaveBeenCalled();
  });

  // Fails when the owner's row offers no way to the selection, when the dialog opens on
  // another source than the row's, or when a saved selection leaves the list unread.
  it("Edit selection opens the dialog for the owner's registered source", async () => {
    writer();
    const ids = {
      worker_id: "5f0c2f0a-3d0e-4b57-8a37-2b6f0d1c9e42",
      profile_digest: "ab".repeat(32),
      connection_id: "9a1b2c3d-4e5f-4a6b-8c7d-0e1f2a3b4c5d",
      source_id: "0b9d7c1e-5a55-4a0e-9a53-6f0f4d1f3c11",
      team_access: false,
    };
    const owned = { ...REGISTERED, owned_by_caller: true, worker: { ...REGISTERED.worker!, ...ids } };
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [owned] });
    sources.inspectKnowledgeSource.mockResolvedValue({
      ...owned,
      worker: { ...owned.worker, resources: ["page/a", "page/b"] },
      documents: [],
    });
    sources.previewWorkerSource.mockResolvedValue({
      status: "ok",
      fingerprint: "f".repeat(64),
      evidence: "sealed-evidence",
      expires_at: Math.floor(Date.now() / 1000) + 600,
      adds: 0,
      removes: 1,
      keeps: 1,
      team_links_end: false,
      retiring: 1,
    });
    sources.registerWorkerSource.mockResolvedValue({ status: "ok", name: "wiki", copies: "retiring", retiring: 1 });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for wiki" }));
    const menu = await screen.findByRole("menu", { name: "Actions for wiki" });
    expect(
      within(menu)
        .getAllByRole("menuitem")
        .map((item) => item.textContent),
    ).toEqual(["Edit selection", "Pause", "Sync now", "What this server supports", "Retire"]);
    await userEvent.click(within(menu).getByRole("menuitem", { name: "Edit selection" }));
    const dialog = await screen.findByRole("dialog", { name: "Edit the selection of wiki" });
    const field = await within(dialog).findByRole<HTMLTextAreaElement>("textbox", { name: "Resource ids" });
    expect(field.value).toBe("page/a\npage/b");
    expect(sources.inspectKnowledgeSource).toHaveBeenCalledWith(
      { org: "acme", namespace: "docs" },
      "wiki",
      expect.anything(),
    );
    await userEvent.clear(field);
    await userEvent.type(field, "page/a");
    await userEvent.click(within(dialog).getByRole("button", { name: "Preview" }));
    expect(await within(dialog).findByText("Adds 0, removes 1, keeps 1.")).toBeInTheDocument();
    await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith("Saved wiki. 1 stored copy will be removed.", "ok"));
    const setup = expect.objectContaining({ replaces: ids.source_id, selection: [{ type: "resource", id: "page/a" }] });
    expect(sources.registerWorkerSource).toHaveBeenCalledWith(
      { org: "acme", namespace: "docs" },
      setup,
      "f".repeat(64),
      "sealed-evidence",
    );
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
  });

  // Fails when the subject that assigned a source is offered no way to its assignment, when
  // the item is not the menu's first, when another subject is offered it, or when a saved
  // assignment leaves the list unread.
  it("the registrant's row offers Edit assignment first", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [MY_NOTES, ASSIGNED_HANDBOOK] });
    sources.inspectKnowledgeSource.mockResolvedValue(MY_NOTES_DETAIL);
    sources.previewAssignment.mockResolvedValue(NOTES_PREVIEW);
    sources.assignSource.mockResolvedValue({ name: "notes", source_id: "s", created: false, changed: true });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable connectedManageable />);
    // An administrator who did not assign a source is not offered its assignment.
    await userEvent.click(await screen.findByRole("button", { name: "Actions for handbook" }));
    const theirs = await screen.findByRole("menu", { name: "Actions for handbook" });
    expect(
      within(theirs)
        .getAllByRole("menuitem")
        .map((item) => item.textContent),
    ).toEqual(["Sync now"]);
    await userEvent.keyboard("{Escape}");
    await userEvent.click(screen.getByRole("button", { name: "Actions for notes" }));
    const menu = await screen.findByRole("menu", { name: "Actions for notes" });
    expect(
      within(menu)
        .getAllByRole("menuitem")
        .map((item) => item.textContent),
    ).toEqual(["Edit assignment", "Pause", "Sync now", "Privacy and retention…", "Retire"]);
    await userEvent.click(within(menu).getByRole("menuitem", { name: "Edit assignment" }));
    const dialog = await screen.findByRole("dialog", { name: "Edit the assignment of notes" });
    const field = await within(dialog).findByRole<HTMLTextAreaElement>("textbox", { name: "Documents" });
    expect(field.value).toBe("page-1");
    expect(sources.inspectKnowledgeSource).toHaveBeenCalledWith(
      { org: "acme", namespace: "docs" },
      "notes",
      expect.anything(),
    );
    await userEvent.type(field, "{Enter}page-2");
    await userEvent.click(within(dialog).getByRole("button", { name: "Review" }));
    // The rule is worded for the place the section is mounted on.
    expect(
      await within(dialog).findByText(
        "Everyone who can see this repository can read the copies. The provider's permissions are not checked.",
      ),
    ).toBeInTheDocument();
    await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith("Saved notes. Its worker lists everything again on its next turn.", "ok"),
    );
    const body = expect.objectContaining({ name: "notes", ref: "conn-7", items: [{ id: "page-1" }, { id: "page-2" }] });
    expect(sources.previewAssignment).toHaveBeenCalledWith({ org: "acme", namespace: "docs" }, body, expect.anything());
    expect(sources.assignSource).toHaveBeenCalledWith({ org: "acme", namespace: "docs" }, body);
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
  });

  // Fails when a server that knows no preview keeps offering an edit it cannot review, or
  // when a section mounted again never offers it again.
  it("an unknown preview operation hides the item until the section is mounted again", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [MY_NOTES] });
    sources.inspectKnowledgeSource.mockResolvedValue(MY_NOTES_DETAIL);
    sources.previewAssignment.mockRejectedValue(new ApiError({ status: 404, message: "Not Found" }));
    const view = render(<SourcesList org="acme" namespace="docs" place={place} manageable connectedManageable />);
    const offered = async () => {
      await userEvent.click(await screen.findByRole("button", { name: "Actions for notes" }));
      const menu = await screen.findByRole("menu", { name: "Actions for notes" });
      return {
        menu,
        labels: within(menu)
          .getAllByRole("menuitem")
          .map((item) => item.textContent),
      };
    };
    const first = await offered();
    expect(first.labels).toEqual(["Edit assignment", "Pause", "Sync now", "Privacy and retention…", "Retire"]);
    await userEvent.click(within(first.menu).getByRole("menuitem", { name: "Edit assignment" }));
    const dialog = await screen.findByRole("dialog", { name: "Edit the assignment of notes" });
    await userEvent.type(await within(dialog).findByRole("textbox", { name: "Documents" }), "{Enter}page-2");
    await userEvent.click(within(dialog).getByRole("button", { name: "Review" }));
    expect(
      await within(dialog).findByText(
        "This server is a release behind and cannot take an assignment yet. Try again after the upgrade. Nothing was saved.",
      ),
    ).toBeInTheDocument();
    expect(within(dialog).queryByRole("button", { name: "Save" })).toBeNull();
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect((await offered()).labels).toEqual(["Pause", "Sync now", "Privacy and retention…", "Retire"]);
    await userEvent.keyboard("{Escape}");
    expect(sources.assignSource).not.toHaveBeenCalled();
    // The browser learns it only from a review: a section mounted again offers the item again.
    view.unmount();
    render(<SourcesList org="acme" namespace="docs" place={place} manageable connectedManageable />);
    expect((await offered()).labels).toEqual([
      "Edit assignment",
      "Pause",
      "Sync now",
      "Privacy and retention…",
      "Retire",
    ]);
  });

  // Fails when a paused source's Sync now can be chosen, or says nothing of why it cannot.
  it("sync now on a paused source is disabled with its reason", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        { ...REGISTERED, paused: true },
        { ...ASSIGNED_NOTES, paused: true },
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable connectedManageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for wiki" }));
    const registered = await screen.findByRole("menu", { name: "Actions for wiki" });
    expect(
      within(registered)
        .getAllByRole("menuitem")
        .map((item) => item.textContent),
    ).toEqual(["Resume", "Sync now", "Held values…", "Privacy and retention…", "Retire"]);
    expect(within(registered).getByRole("menuitem", { name: "Sync now" })).toHaveAttribute("aria-disabled", "true");
    expect(within(registered).getByText("Paused")).toBeInTheDocument();
    await userEvent.keyboard("{Escape}");
    // An administrator who did not assign it: Sync now alone, with who paused it.
    await userEvent.click(screen.getByRole("button", { name: "Actions for notes" }));
    const assigned = await screen.findByRole("menu", { name: "Actions for notes" });
    expect(within(assigned).getByRole("menuitem", { name: "Sync now" })).toHaveAttribute("aria-disabled", "true");
    expect(within(assigned).getByText("Paused by sa:host-control")).toBeInTheDocument();
    expect(sources.syncKnowledgeSourceNow).not.toHaveBeenCalled();
  });

  // Fails when a worker source's Retire offers a choice the server does not serve, words a
  // registration as a shared source, or claims more of the copies than the answer's word.
  it("retire says what happens to the copies for each kind", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [REGISTERED, { ...ASSIGNED_NOTES, managed_by: "alice" }],
    });
    sources.removeKnowledgeSource
      .mockResolvedValueOnce({ name: "wiki", documents_pending: 0, copies: "retiring" })
      .mockResolvedValueOnce({ name: "notes", documents_pending: 0, copies: "none" });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable connectedManageable />);
    const retire = async (name: string, description: string) => {
      await userEvent.click(await screen.findByRole("button", { name: `Actions for ${name}` }));
      const menu = await screen.findByRole("menu", { name: `Actions for ${name}` });
      await userEvent.click(within(menu).getByRole("menuitem", { name: "Retire" }));
      const dialog = await screen.findByRole("dialog", { name: `Retire ${name}?` });
      expect(within(dialog).getByText(description)).toBeInTheDocument();
      expect(within(dialog).queryByRole("checkbox")).toBeNull();
      await userEvent.type(within(dialog).getByLabelText(/to confirm/), name);
      await userEvent.click(within(dialog).getByRole("button", { name: "Retire source" }));
      await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    };
    await retire("wiki", "Loom stops reading this source. Its stored copies, which only its owner reads, are removed.");
    expect(toast).toHaveBeenLastCalledWith("Retired wiki. Its stored copies will be removed.", "ok");
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
    await retire(
      "notes",
      "Loom stops syncing this source and removes the copies it wrote. Every reader of the namespace reads them until then.",
    );
    expect(toast).toHaveBeenLastCalledWith("Retired notes. Nothing is stored for this source.", "ok");
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(3));
  });

  // Fails when a registration's state is shown to a reader the server answered none, or
  // hidden from the owner it answered.
  it("the owner's row shows its state and another reader's does not", async () => {
    writer();
    const state = { status: "ok", last_synced_at: "2026-01-01T00:10:00Z", requested_at: "2026-01-01T00:20:00Z" };
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        { ...REGISTERED, owned_by_caller: true, worker: { ...REGISTERED.worker, ...state } },
        // Another person's: the server answers this caller no state.
        { ...REGISTERED, name: "handbook", worker: { ...REGISTERED.worker, status: null } },
        {
          ...REGISTERED,
          name: "fresh",
          owned_by_caller: true,
          worker: { ...REGISTERED.worker, status: "", last_synced_at: "", requested_at: "" },
        },
        {
          ...REGISTERED,
          name: "refused",
          owned_by_caller: true,
          worker: { ...REGISTERED.worker, status: "denied", last_synced_at: "2026-01-01T00:10:00Z", requested_at: "" },
        },
        // Read live: no turn ever records a state for it.
        {
          ...REGISTERED,
          name: "inbox",
          owned_by_caller: true,
          worker: { mode: "live", resource_count: 2, status: "", last_synced_at: "", requested_at: "" },
        },
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    const row = (name: string) => screen.getByRole("button", { name }).closest("li")!;
    await screen.findByRole("button", { name: "wiki" });
    expect(within(row("wiki")).getByText("Synced")).toBeInTheDocument();
    expect(row("wiki")).toHaveTextContent(/synced .*refresh requested /);
    expect(within(row("wiki")).queryByText("Sync state is not shown for worker sources")).toBeNull();
    expect(within(row("handbook")).getByText("Sync state is not shown for worker sources")).toBeInTheDocument();
    expect(row("handbook")).not.toHaveTextContent(/Synced|refresh requested/);
    // Nothing recorded yet: the words alone, with no time.
    expect(within(row("fresh")).getByText("Not synced yet")).toBeInTheDocument();
    expect(row("fresh").querySelector("time")).toBeNull();
    expect(within(row("refused")).getByText("Access was denied at the source")).toBeInTheDocument();
    expect(row("refused").querySelectorAll("time")).toHaveLength(1);
    expect(row("refused")).not.toHaveTextContent("refresh requested");
    // No turn read a resource early, or an older server answered no such field: no line.
    for (const name of ["wiki", "handbook", "fresh", "refused"]) {
      expect(row(name)).not.toHaveTextContent("change notice");
    }
    // A live registration is never synced: its mode is all the row says of its state.
    expect(row("inbox")).toHaveTextContent("read live");
    expect(row("inbox")).not.toHaveTextContent("Not synced yet");
    expect(row("inbox")).not.toHaveTextContent("Sync state is not shown for worker sources");
  });

  // Fails when a turn that read a resource early leaves no line on the row of a caller
  // the server answered the time to, when the line replaces the row's status or its
  // sync time, or when an empty time or a row with no `worker` block draws it.
  it("says when a turn last refreshed a resource early after a change notice", async () => {
    writer();
    const state = { status: "ok", last_synced_at: "2026-01-01T00:10:00Z", requested_at: "" };
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        {
          ...REGISTERED,
          owned_by_caller: true,
          worker: { ...REGISTERED.worker, ...state, hinted_at: "2026-01-01T00:05:00Z" },
        },
        {
          ...REGISTERED,
          name: "quiet",
          owned_by_caller: true,
          worker: { ...REGISTERED.worker, ...state, hinted_at: "" },
        },
        LISTED.sources[0]!,
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    const row = (name: string) => screen.getByRole("button", { name }).closest("li")!;
    await screen.findByRole("button", { name: "wiki" });
    expect(row("wiki")).toHaveTextContent(/synced .*refreshed early after a change notice /);
    expect(within(row("wiki")).getByText("Synced")).toBeInTheDocument();
    expect(row("wiki").querySelectorAll("time")).toHaveLength(2);
    expect(row("quiet")).not.toHaveTextContent("change notice");
    expect(row("quiet").querySelectorAll("time")).toHaveLength(1);
    expect(row(LISTED.sources[0]!.name)).not.toHaveTextContent("change notice");
  });

  // Fails when a paused source reads as a running one to a reader with no menu.
  it("every reader sees the paused badge", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "rae", org: "acme", roles: ["viewer"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        { ...REGISTERED, paused: true },
        { ...ASSIGNED_NOTES, paused: true },
        { ...REGISTERED, name: "running" },
        LISTED.sources[0]!,
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    const row = (name: string) => screen.getByRole("button", { name }).closest("li")!;
    await screen.findByRole("button", { name: "wiki" });
    expect(within(row("wiki")).getByText("Paused")).toBeInTheDocument();
    expect(within(row("notes")).getByText("Paused")).toBeInTheDocument();
    expect(within(row("running")).queryByText("Paused")).toBeNull();
    expect(within(row("design-docs")).queryByText("Paused")).toBeNull();
    // A reader is offered no item and no state of a registration.
    expect(screen.queryByRole("button", { name: /^Actions for/ })).toBeNull();
    expect(within(row("wiki")).getByText("Sync state is not shown for worker sources")).toBeInTheDocument();
  });

  // Fails when a source whose field profile changed reads as one whose copies all passed
  // the field profile it reads through now, or another source shows the badge.
  it("every reader sees that an assigned source's field profile changed", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "rae", org: "acme", roles: ["viewer"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        { ...ASSIGNED_NOTES, sync: { ...ASSIGNED_NOTES.sync, profile_changed: true } },
        { ...ASSIGNED_HANDBOOK, sync: { ...ASSIGNED_HANDBOOK.sync, profile_changed: false } },
        LISTED.sources[0]!,
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    const row = (name: string) => screen.getByRole("button", { name }).closest("li")!;
    await screen.findByRole("button", { name: "notes" });
    expect(within(row("notes")).getByText("Field profile changed: rewriting at next full pass")).toBeInTheDocument();
    expect(row("handbook")).not.toHaveTextContent("profile changed");
    expect(row("design-docs")).not.toHaveTextContent("profile changed");
  });

  it("a worker source shows its mode and interval", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["viewer"] } });
    const registered = {
      ...LISTED.sources[0]!,
      kind: "mcp",
      credential_mode: "worker",
      access: "mirrored",
      sync: { ...LISTED.sources[0]!.sync, status: "", last_synced_at: "" },
    };
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        {
          ...registered,
          name: "wiki",
          worker: { mode: "selected_refresh", interval_seconds: 900, resource_count: 2 },
          access_rule: { reader_policy: "owner_only", stores_copy: true, later_matches: false },
        },
        {
          ...registered,
          name: "handbook",
          worker: { mode: "live", interval_seconds: null, resource_count: 1 },
          access_rule: { reader_policy: "owner_only", stores_copy: false, later_matches: false },
        },
        // A registration the server could not read answers no block: the kind alone.
        { ...registered, name: "unread", worker: null, access_rule: { reader_policy: "not_stated" } },
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    const row = (name: string) => screen.getByRole("button", { name }).closest("li")!;
    await screen.findByRole("button", { name: "wiki" });
    expect(within(row("wiki")).getByText("refreshed every 15 minutes, copy stored")).toBeInTheDocument();
    expect(within(row("handbook")).getByText("read live")).toBeInTheDocument();
    expect(within(row("unread")).queryByText(/refreshed|read live|snapshot/)).toBeNull();
    // The mode is its freshness statement; its sync state stays unshown.
    expect(screen.getAllByText("Sync state is not shown for worker sources")).toHaveLength(3);
  });

  it("names a worker source's kind in words", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [{ ...LISTED.sources[0]!, kind: "mcp" }],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    expect(await screen.findByText("worker source")).toBeInTheDocument();
  });

  it("names who syncs and who manages an assigned source, and offers only Sync now on it", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        {
          ...LISTED.sources[0]!,
          kind: "mcp",
          credential_mode: "worker",
          items: [{ id: "page-1" }],
          worker_subject: "sa:fleet:scout",
          managed_by: "sa:host-control",
        },
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable connectedManageable />);
    const name = await screen.findByRole("button", { name: "design-docs" });
    const row = name.closest("li")!;
    expect(row).toHaveTextContent("Synced by sa:fleet:scout. Managed by sa:host-control.");
    // Its sync state is every reader's to see.
    expect(within(row).getByText("Synced")).toBeInTheDocument();
    expect(screen.queryByText("Sync state is not shown for worker sources")).not.toBeInTheDocument();
    // Only the subject that assigned it changes the row: no Edit, Check, credential, Retire
    // or Push item for anyone else.
    await userEvent.click(screen.getByRole("button", { name: "Actions for design-docs" }));
    const menu = await screen.findByRole("menu", { name: "Actions for design-docs" });
    const items = within(menu).getAllByRole("menuitem");
    expect(items.map((item) => item.textContent)).toEqual(["Sync now"]);
    expect(items[0]).not.toHaveAttribute("aria-disabled");
  });

  it("offers Retire on a service account's source to the subject that assigned it", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    const assigned = {
      ...LISTED.sources[0]!,
      kind: "mcp",
      credential_mode: "worker",
      items: [{ id: "space-1" }],
      worker_subject: "sa:docs-sync",
    };
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        { ...assigned, name: "handbook", managed_by: "alice" },
        { ...assigned, name: "wiki", managed_by: "bob" },
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    // One sentence, whoever syncs and whoever manages: a service account and a person here.
    const row = (await screen.findByRole("button", { name: "handbook" })).closest("li")!;
    expect(row).toHaveTextContent("Synced by sa:docs-sync. Managed by alice.");
    // The server takes its removal only from the subject that assigned it.
    await userEvent.click(screen.getByRole("button", { name: "Actions for wiki" }));
    const theirs = await screen.findByRole("menu", { name: "Actions for wiki" });
    expect(
      within(theirs)
        .getAllByRole("menuitem")
        .map((item) => item.textContent),
    ).toEqual(["Sync now"]);
    await userEvent.keyboard("{Escape}");
    await userEvent.click(screen.getByRole("button", { name: "Actions for handbook" }));
    const mine = await screen.findByRole("menu", { name: "Actions for handbook" });
    expect(
      within(mine)
        .getAllByRole("menuitem")
        .map((item) => item.textContent),
    ).toEqual(["Edit assignment", "Sync now", "Privacy and retention…", "Retire"]);
    // Its copies always go with it: the dialog says so and offers no choice.
    await userEvent.click(within(mine).getByRole("menuitem", { name: "Retire" }));
    expect(await screen.findByText(/removes the copies it wrote/)).toBeInTheDocument();
    expect(screen.queryByRole("checkbox")).not.toBeInTheDocument();
  });

  it("offers the subject that assigned a source its Retire where it cannot ask for a sync", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["viewer"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        {
          ...LISTED.sources[0]!,
          kind: "mcp",
          credential_mode: "worker",
          worker_subject: "sa:docs-sync",
          managed_by: "alice",
        },
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for design-docs" }));
    const menu = await screen.findByRole("menu", { name: "Actions for design-docs" });
    expect(
      within(menu)
        .getAllByRole("menuitem")
        .map((item) => item.textContent),
    ).toEqual(["Retire"]);
  });

  it("says what a blocked assigned source waits for, and why a withdrawn one cannot be synced", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    const assigned = {
      ...LISTED.sources[0]!,
      kind: "mcp",
      credential_mode: "worker",
      items: [{ id: "page-1" }],
      worker_subject: "sa:fleet:scout",
      managed_by: "sa:host-control",
    };
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        { ...assigned, name: "blocked-notes", sync: { ...assigned.sync, status: "blocked", reason: "server_off" } },
        { ...assigned, name: "withdrawn-notes", sync: { ...assigned.sync, status: "revoked", reason: "" } },
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const blocked = (await screen.findByRole("button", { name: "blocked-notes" })).closest("li")!;
    expect(within(blocked).getByText("Blocked")).toBeInTheDocument();
    expect(blocked).toHaveTextContent("The connection was turned off for this agent.");
    const withdrawn = screen.getByRole("button", { name: "withdrawn-notes" }).closest("li")!;
    expect(within(withdrawn).getByText("Access withdrawn")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Actions for withdrawn-notes" }));
    const menu = await screen.findByRole("menu", { name: "Actions for withdrawn-notes" });
    expect(within(menu).getByRole("menuitem", { name: "Sync now" })).toHaveAttribute("aria-disabled", "true");
    expect(
      within(menu).getByText("Access was withdrawn at the provider. Assign the source again to sync it."),
    ).toBeInTheDocument();
  });

  // Fails when a native row in a remedy status shows the raw code or the upstream's words in
  // place of what to do, or a failed row loses its error.
  it("shows a remedy status's tip as the row's line, and a failed row its error", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    const base = LISTED.sources[0]!;
    const action = "Ask an admin of the upstream account to turn the API back on.";
    const offError = "the upstream API is turned off (accessnotconfigured)";
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        {
          ...base,
          name: "off-docs",
          sync: {
            ...base.sync,
            status: "upstream_disabled",
            error: offError,
            disabled: { reason: "accessnotconfigured", action, at: "2026-01-01T00:20:00Z" },
          },
        },
        {
          ...base,
          name: "held-docs",
          sync: { ...base.sync, status: "dependency_hold", error: "dependency_hold" },
        },
        {
          ...base,
          name: "budget-docs",
          sync: { ...base.sync, status: "upstream_budget_unavailable", error: "upstream_budget_unavailable" },
        },
        { ...base, name: "failed-docs", sync: { ...base.sync, status: "failed", error: "http_500" } },
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const off = (await screen.findByRole("button", { name: "off-docs" })).closest("li")!;
    expect(within(off).getByText("Upstream API turned off")).toBeInTheDocument();
    expect(within(off).getByText(action)).toBeInTheDocument();
    expect(off).not.toHaveTextContent(offError);
    const held = screen.getByRole("button", { name: "held-docs" }).closest("li")!;
    expect(held).toHaveTextContent("Nothing is charged to the items; the next try is at the next pass.");
    expect(held).not.toHaveTextContent("dependency_hold");
    const budget = screen.getByRole("button", { name: "budget-docs" }).closest("li")!;
    expect(budget).toHaveTextContent("Loom could not check the upstream's rate limit");
    expect(budget).not.toHaveTextContent("upstream_budget_unavailable");
    const failed = screen.getByRole("button", { name: "failed-docs" }).closest("li")!;
    expect(within(failed).getByText("http_500")).toBeInTheDocument();
  });

  it("shows a namespace admin an assigned source's access counts, and nothing when none is answered", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        {
          ...ASSIGNED_NOTES,
          access: "mirrored",
          access_rule: { reader_policy: "source_permission_checked", stores_copy: true, later_matches: false },
          access_stale: 4,
          access_missing: 2,
          withheld_n1: 0,
        },
        { ...ASSIGNED_HANDBOOK, access_stale: 0, access_missing: 0, withheld_n1: 0 },
        { ...ASSIGNED_NOTES, name: "viewer-notes" },
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const notes = (await screen.findByRole("button", { name: "notes" })).closest("li")!;
    expect(within(notes).getByTestId("access-counts")).toHaveTextContent(
      "4 copies withheld because their access list is older than its bound; 2 documents not stored because they have no list",
    );
    expect(within(notes).getByRole("link", { name: /What to do/ })).toHaveAttribute(
      "href",
      "https://loom.clickhouse.com/docs/operations/alerts#loomaccessliststale",
    );
    expect(within(notes).getByText("Who reads")).toBeInTheDocument();
    const handbook = screen.getByRole("button", { name: "handbook" }).closest("li")!;
    expect(within(handbook).queryByTestId("access-counts")).toBeNull();
    const other = screen.getByRole("button", { name: "viewer-notes" }).closest("li")!;
    expect(within(other).queryByTestId("access-counts")).toBeNull();
  });

  it("says an assigned source's copies were removed because nobody checked its connection", async () => {
    const assigned = {
      ...LISTED.sources[0]!,
      kind: "mcp",
      credential_mode: "worker",
      worker_subject: "sa:fleet:scout",
      managed_by: "sa:host-control",
    };
    const sync = { ...assigned.sync, status: "ok", last_synced_at: "2026-03-02T09:00:00+00:00" };
    const expired = { ...sync, verified_at: sync.last_synced_at, copies_expired_at: "2026-03-09T09:20:00+00:00" };
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        { ...assigned, name: "expired-notes", sync: expired },
        { ...assigned, name: "served-notes", sync: { ...sync, verified_at: sync.last_synced_at } },
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    const row = (await screen.findByRole("button", { name: "expired-notes" })).closest("li")!;
    expect(row).toHaveTextContent(
      "Copies removed: the connection was not checked for 7 days. They are imported again at the next sync.",
    );
    expect(screen.getByRole("button", { name: "served-notes" }).closest("li")).not.toHaveTextContent("Copies removed");
  });

  const ASSIGNED = {
    ...LISTED.sources[0]!,
    kind: "mcp",
    credential_mode: "worker",
    worker_subject: "sa:fleet:scout",
    managed_by: "sa:host-control",
  };

  it("the line shows the two counts", async () => {
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [ASSIGNED],
      copy_counts: { expired_sources_week: 1, silent_sources: 2 },
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    expect(
      await screen.findByText("2 sources not verified for more than a day. Copies expired this week: 1 source."),
    ).toBeInTheDocument();
    // Each sentence stands alone, in the singular for one source.
    expect(copyCountsLine({ expired_sources_week: 0, silent_sources: 1 })).toBe(
      "1 source not verified for more than a day.",
    );
    expect(copyCountsLine({ expired_sources_week: 3, silent_sources: 0 })).toBe("Copies expired this week: 3 sources.");
  });

  it("the line is absent at zero and from an older server", async () => {
    for (const copy_counts of [{ expired_sources_week: 0, silent_sources: 0 }, undefined]) {
      sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [ASSIGNED], copy_counts });
      render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
      await screen.findByRole("button", { name: "design-docs" });
      expect(screen.queryByText(/not verified for more than a day/)).not.toBeInTheDocument();
      expect(screen.queryByText(/Copies expired this week/)).not.toBeInTheDocument();
      cleanup();
    }
    expect(copyCountsLine(undefined)).toBe("");
    expect(copyCountsLine(null)).toBe("");
  });

  it("a silent row says for how many days", async () => {
    const ago = (hours: number) => new Date(Date.now() - hours * 3_600_000).toISOString();
    const sync = { ...ASSIGNED.sync, status: "ok", verified_at: ago(3 * 24 + 5) };
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        { ...ASSIGNED, name: "quiet-notes", sync: { ...sync, silent: true } },
        { ...ASSIGNED, name: "paused-notes", sync: { ...sync, silent: false } },
        { ...ASSIGNED, name: "older-server-notes", sync },
        // A source that is not assigned never carries the mark, whatever the server sent.
        { ...LISTED.sources[0]!, name: "shared-docs", sync: { ...sync, silent: true } },
      ],
      copy_counts: { expired_sources_week: 0, silent_sources: 1 },
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    const row = (await screen.findByRole("button", { name: "quiet-notes" })).closest("li")!;
    expect(row).toHaveTextContent("Not verified for 3 days");
    for (const name of ["paused-notes", "older-server-notes", "shared-docs"])
      expect(screen.getByRole("button", { name }).closest("li")).not.toHaveTextContent("Not verified for");
    // One day in the singular; a source never verified counts from its creation.
    const now = new Date("2026-03-10T12:00:00Z");
    const silent = { ...ASSIGNED.sync, silent: true };
    expect(silentLine({ ...silent, verified_at: "2026-03-09T06:00:00Z" }, "2026-01-01T00:00:00Z", now)).toBe(
      "Not verified for 1 day",
    );
    expect(silentLine({ ...silent, verified_at: "" }, "2026-03-05T12:00:00Z", now)).toBe("Not verified for 5 days");
    expect(silentLine({ ...silent, silent: false }, "2026-03-05T12:00:00Z", now)).toBe("");
  });

  const hoursFromNow = (hours: number) => new Date(Date.now() + hours * 3_600_000).toISOString();
  // An assigned source nobody verified for two days: withheld for twelve hours, deleted
  // in five days.
  const WITHHELD = {
    ...ASSIGNED.sync,
    status: "ok",
    verified_at: "2026-03-02T09:00:00+00:00",
    copies_withheld_at: hoursFromNow(-12),
    copies_delete_at: hoursFromNow(120),
    copies_withheld: 42,
  };
  const NO_COUNTS = { expired_sources_week: 0, silent_sources: 0 };

  function section(manageable = false) {
    const panel = document.createElement("div");
    document.body.append(panel);
    render(
      <SourcesList org="acme" namespace="docs" place={place} manageable={manageable} section="Sources" panel={panel} />,
    );
    return panel;
  }

  // Fails when a withheld source's row reads "Synced", says nothing of its copies, says it
  // twice, or keeps the "Not verified for" line beside it; when a status that names its own
  // remedy loses its badge; or when a served source or one that is not assigned says it.
  it("the card says how many copies are withheld and when they go", async () => {
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        { ...ASSIGNED, name: "withheld-notes", sync: { ...WITHHELD, silent: true } },
        {
          ...ASSIGNED,
          name: "reconnect-notes",
          sync: { ...WITHHELD, status: "needs_reconnect", copies_withheld: 1 },
        },
        {
          ...ASSIGNED,
          name: "served-notes",
          sync: { ...WITHHELD, copies_withheld_at: hoursFromNow(12), copies_withheld: null },
        },
        { ...LISTED.sources[0]!, name: "shared-docs", sync: WITHHELD },
      ],
      copy_counts: { ...NO_COUNTS, withheld_sources: 2 },
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    const row = (await screen.findByRole("button", { name: "withheld-notes" })).closest("li")!;
    const until = listTimeTitle(WITHHELD.copies_delete_at);
    expect(
      within(row).getAllByText(
        `42 copies withheld: not verified since Mar 2, 2026, 09:00 UTC. Deleted on ${until} unless the worker verifies them.`,
      ),
    ).toHaveLength(1);
    expect(within(row).getByText("Copies withheld")).toBeInTheDocument();
    expect(within(row).queryByText("Synced")).toBeNull();
    expect(row).not.toHaveTextContent("Not verified for");
    const reconnect = screen.getByRole("button", { name: "reconnect-notes" }).closest("li")!;
    expect(within(reconnect).getByText("Needs reconnecting")).toBeInTheDocument();
    expect(reconnect).toHaveTextContent("1 copy withheld: not verified since");
    for (const name of ["served-notes", "shared-docs"])
      expect(screen.getByRole("button", { name }).closest("li")).not.toHaveTextContent(/withheld/i);
  });

  // Fails when a source whose turns arrive less often than a bound says nothing under its
  // row, says it above the withheld line, or a source that is not assigned says it.
  it("a flagged source shows its sentence under its row", async () => {
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        { ...ASSIGNED, name: "weekly-notes", sync: { ...WITHHELD, outside_bound: "withhold" } },
        { ...ASSIGNED, name: "rare-notes", sync: { ...ASSIGNED.sync, outside_bound: "delete" } },
        { ...LISTED.sources[0]!, name: "shared-docs", sync: { ...WITHHELD, outside_bound: "delete" } },
      ],
      copy_counts: { ...NO_COUNTS, withheld_sources: 1 },
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    const row = (await screen.findByRole("button", { name: "weekly-notes" })).closest("li")!;
    const sentence = within(row).getByText(
      "Turns arrive less often than the bound: its copies will be withheld between turns.",
    );
    const withheld = within(row).getByText(/42 copies withheld: not verified since/);
    expect(withheld.compareDocumentPosition(sentence) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(screen.getByRole("button", { name: "rare-notes" }).closest("li")).toHaveTextContent(
      "Turns arrive less often than the bound: its copies will be deleted between turns.",
    );
    expect(screen.getByRole("button", { name: "shared-docs" }).closest("li")).not.toHaveTextContent(/Turns arrive/);
  });

  // Fails when a source inside both bounds, or one from a server that sends no flag, or
  // one flagged with a word this build does not know, says its turns are too far apart.
  it("a source without a flag shows none", async () => {
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        { ...ASSIGNED, name: "inside-notes", sync: { ...ASSIGNED.sync, outside_bound: "", verified_gap_seconds: 900 } },
        { ...ASSIGNED, name: "older-notes" },
        { ...ASSIGNED, name: "newer-notes", sync: { ...ASSIGNED.sync, outside_bound: "archive" } },
      ],
      copy_counts: NO_COUNTS,
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    await screen.findByRole("button", { name: "inside-notes" });
    for (const name of ["inside-notes", "older-notes", "newer-notes"])
      expect(screen.getByRole("button", { name }).closest("li")).not.toHaveTextContent(/Turns arrive/);
  });

  // Fails when the Library's Sources button says nothing while a source's copies are
  // withheld, or carries the mark when none is.
  it("the toggle is marked when a source's copies are withheld", async () => {
    sources.listKnowledgeSources.mockResolvedValue({ ...LISTED, copy_counts: { ...NO_COUNTS, withheld_sources: 0 } });
    let panel = section();
    const plain = await screen.findByRole("button", { name: "Sources (1)" });
    const icons = plain.querySelectorAll("svg").length;
    panel.remove();
    cleanup();

    sources.listKnowledgeSources.mockResolvedValue({ ...LISTED, copy_counts: { ...NO_COUNTS, withheld_sources: 1 } });
    panel = section();
    const marked = await screen.findByRole("button", { name: "Sources (1): 1 source has withheld copies" });
    expect(marked).toHaveTextContent("Sources (1)");
    expect(marked.querySelectorAll("svg")).toHaveLength(icons + 1);
    await userEvent.hover(marked);
    expect(await screen.findByRole("tooltip")).toHaveTextContent("Sources (1): 1 source has withheld copies");
    panel.remove();
  });

  // Fails when a link or a reload with `sources=open` shows the section closed, when
  // another value opens it, or when an open section hides the list's failed state.
  it("the address parameter opens the section", async () => {
    sources.listKnowledgeSources.mockResolvedValue(LISTED);
    history.replaceState(null, "", "/documents?namespace=docs&sources=open");
    let panel = section();
    expect(await within(panel).findByRole("button", { name: "design-docs" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Sources (1)" })).toHaveAttribute("aria-expanded", "true");
    panel.remove();
    cleanup();

    history.replaceState(null, "", "/documents?sources=closed");
    panel = section();
    expect(await screen.findByRole("button", { name: "Sources (1)" })).toHaveAttribute("aria-expanded", "false");
    expect(panel).toBeEmptyDOMElement();
    panel.remove();
    cleanup();

    // A failed read hides a reader's toggle; a panel the address opened shows the failure.
    history.replaceState(null, "", "/documents?sources=open");
    sources.listKnowledgeSources.mockRejectedValue(failure());
    panel = section();
    expect(await within(panel).findByRole("button", { name: "Retry" })).toBeInTheDocument();
    expect(panel).toHaveTextContent("req-7f3a");
    expect(screen.queryByRole("button", { name: /^Sources/ })).toBeNull();
    panel.remove();
    cleanup();

    // Closed, the failed read shows nothing at all.
    history.replaceState(null, "", "/documents");
    panel = section();
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(4));
    await act(async () => {
      await sources.listKnowledgeSources.mock.results[3]?.value.catch(() => {});
    });
    expect(screen.queryByRole("button", { name: /^Sources/ })).toBeNull();
    expect(panel).toBeEmptyDOMElement();
    panel.remove();
  });

  // Fails when the address does not follow the toggle, so a reload or a copied link shows
  // the section in another state, or when the toggle drops a key that is not its own.
  it("closing the section drops the address parameter", async () => {
    sources.listKnowledgeSources.mockResolvedValue(LISTED);
    history.replaceState(null, "", "/documents?collection=c1");
    const panel = section();
    const toggle = await screen.findByRole("button", { name: "Sources (1)" });
    await userEvent.click(toggle);
    expect(window.location.search).toBe("?collection=c1&sources=open");
    expect(await within(panel).findByRole("button", { name: "design-docs" })).toBeInTheDocument();
    await userEvent.click(toggle);
    expect(window.location.search).toBe("?collection=c1");
    expect(panel).toBeEmptyDOMElement();
    panel.remove();
  });

  describe("the Library's Sources panel", () => {
    const OTHER: KnowledgeSourceList = { enabled: true, sources: [{ ...LISTED.sources[0]!, name: "other-docs" }] };
    beforeEach(() => {
      sources.listKnowledgeSources.mockImplementation(async (scope: { namespace: string }) =>
        scope.namespace === "docs" ? LISTED : OTHER,
      );
      useStore.setState({
        view: "knowledge",
        identity: { org: "acme", namespace: "docs", agent: "loom-ui" },
        pendingDocSourceUri: null,
      });
    });
    afterEach(() => {
      useStore.setState({ identity: null, pendingDocSourceUri: null });
      history.replaceState(null, "", "/");
    });

    /** The Library as the app draws it: the page's h1, the section's list for the picked
     *  namespace, the panel it opens into, and the arrival a navigation makes. */
    function Library() {
      const namespace = useStore((s) => s.identity?.namespace ?? "");
      const navSeq = useStore((s) => s.navSeq);
      const [panel, setPanel] = useState<HTMLDivElement | null>(null);
      useEffect(() => {
        if (navSeq === 0) return;
        const s = useStore.getState();
        arriveAt(s.navNote, s.arriveFocus);
      }, [navSeq]);
      return (
        <>
          <div id="loom-nav-status" role="status" />
          <main id="main">
            <h1>Library</h1>
            <SourcesList
              org="acme"
              namespace={namespace}
              place={place}
              manageable={false}
              section="Sources"
              panel={panel}
            />
            <div ref={setPanel} />
          </main>
        </>
      );
    }
    const tab = (name: string) => screen.getByRole("tab", { name });

    // Fails when the rail's entry needs a remount to open the panel, or opens it on another
    // tab than Sources.
    it("opens from the rail on the Sources tab", async () => {
      history.replaceState(null, "", "/library?namespace=docs");
      render(<Library />);
      await screen.findByRole("button", { name: "Sources (1)" });
      const railEntry = must(
        MAIN.find((m) => m.label === "Document sources"),
        "the Document sources entry",
      );
      act(() => openRailItem(railEntry));
      expect(await screen.findByRole("button", { name: "design-docs" })).toBeInTheDocument();
      expect(tab("Sources")).toHaveAttribute("aria-selected", "true");
      expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(1);
    });

    // Fails when a namespace switch closes the panel, or leaves the namespace left's
    // sources in it.
    it("stays open across a namespace switch and lists the new namespace's sources", async () => {
      history.replaceState(null, "", "/library?namespace=docs&sources=open");
      render(<Library />);
      expect(await screen.findByRole("button", { name: "design-docs" })).toBeInTheDocument();
      act(() => useStore.getState().setIdentity({ org: "acme", namespace: "other", agent: "loom-ui" }));
      expect(await screen.findByRole("button", { name: "other-docs" })).toBeInTheDocument();
      expect(screen.queryByRole("button", { name: "design-docs" })).toBeNull();
      expect(new URLSearchParams(window.location.search).get("sources")).toBe("open");
    });

    // Fails when the toggle drops a key that is not its own, leaves the panel's tab behind
    // when it closes, moves the focus off itself, or says nothing of what it did.
    it("navigates on each press, keeps the focus and says what opened or closed", async () => {
      history.replaceState(null, "", "/library?namespace=docs&collection=c1");
      const user = userEvent.setup();
      render(<Library />);
      const toggle = await screen.findByRole("button", { name: "Sources (1)" });
      const before = useStore.getState().navSeq;
      await user.click(toggle);
      expect(useStore.getState().navSeq).toBe(before + 1);
      expect(window.location.search).toBe("?namespace=docs&collection=c1&sources=open");
      await waitFor(() => expect(document.getElementById("loom-nav-status")).toHaveTextContent("Document sources"));
      expect(toggle).toHaveFocus();
      await user.click(tab("Live"));
      expect(window.location.search).toBe("?namespace=docs&collection=c1&sources=open&sources_tab=live");
      await user.click(toggle);
      expect(window.location.search).toBe("?namespace=docs&collection=c1");
      await waitFor(() =>
        expect(document.getElementById("loom-nav-status")).toHaveTextContent("Document sources closed"),
      );
      expect(toggle).toHaveFocus();
    });

    // Fails when a press reopens the document already open: the Library reads a pending
    // document again and resets its preview.
    it("keeps an open document in the address and pending none", async () => {
      history.replaceState(null, "", "/library?namespace=docs&doc=drive%2Fa.md");
      const user = userEvent.setup();
      render(<Library />);
      await user.click(await screen.findByRole("button", { name: "Sources (1)" }));
      expect(new URLSearchParams(window.location.search).get("doc")).toBe("drive/a.md");
      expect(useStore.getState().pendingDocSourceUri).toBeNull();
      await user.click(screen.getByRole("button", { name: "Sources (1)" }));
      expect(new URLSearchParams(window.location.search).get("doc")).toBe("drive/a.md");
      expect(useStore.getState().pendingDocSourceUri).toBeNull();
    });

    // Fails when a row stops naming what the list's columns say, or a server that sends no
    // mode or progress shows anything but a dash for them.
    it("each row shows the list's columns, with a dash for what the server does not send", async () => {
      history.replaceState(null, "", "/library?namespace=docs&sources=open");
      render(<Library />);
      const row = (await screen.findByRole("button", { name: "design-docs" })).closest("li")!;
      const terms = [...row.querySelectorAll("dt")].map((dt) => dt.textContent);
      expect(terms).toEqual(["Kind", "Mode", "Progress", "Who reads", "Last success"]);
      const value = (term: string) =>
        [...row.querySelectorAll("dt")].find((dt) => dt.textContent === term)?.nextElementSibling?.textContent;
      expect(value("Mode")).toBe("—");
      expect(value("Progress")).toBe("—");
      expect(value("Kind")).toBe("Google Drive");
    });
  });

  describe("a person's own worker accounts", () => {
    afterEach(() => sources.listWorkerAccounts.mockReset());

    // Fails when a deployment with no source worker, a caller the server refuses or a
    // server without the op shows an entry that opens on nothing, or an error for it.
    it.each([
      ["denied", () => Promise.resolve({ status: "denied" })],
      ["unavailable", () => Promise.resolve({ status: "unavailable" })],
      ["absent", () => Promise.reject(new ApiError({ status: 404 }))],
      ["failing", () => Promise.reject(failure())],
    ])(
      "the worker accounts entry is hidden when the probe is denied, unavailable or absent: %s",
      async (_name, answer) => {
        sources.listKnowledgeSources.mockResolvedValue(LISTED);
        sources.listWorkerAccounts.mockImplementation(answer);
        history.replaceState(null, "", "/documents?namespace=docs&sources=open");
        const panel = section(true);
        await within(panel).findByRole("button", { name: "design-docs" });
        await waitFor(() => expect(sources.listWorkerAccounts).toHaveBeenCalledTimes(1));
        await act(async () => {
          await sources.listWorkerAccounts.mock.results[0]?.value.catch(() => {});
        });
        // One row is asked for: the answer's status is all the entry reads.
        expect(sources.listWorkerAccounts).toHaveBeenCalledWith("acme", "docs", { limit: 1 }, expect.anything());
        expect(screen.queryByRole("button", { name: "Worker accounts" })).toBeNull();
        expect(screen.queryByRole("alert")).toBeNull();
        panel.remove();
      },
    );

    // Fails when the entry waits on the right to add a source (the server decides who may
    // hold an account), is probed again by a refresh, or opens nothing.
    it("the entry is shown to a reader when the probe answers ok, and opens the dialog", async () => {
      sources.listKnowledgeSources.mockResolvedValue(LISTED);
      sources.listWorkerAccounts.mockResolvedValue({ status: "ok", profiles: [] });
      history.replaceState(null, "", "/documents?namespace=docs&sources=open");
      const panel = section();
      const entry = await within(panel).findByRole("button", { name: "Worker accounts" });
      expect(screen.queryByRole("button", { name: "Add a source" })).toBeNull();
      await userEvent.click(within(panel).getByRole("button", { name: "Refresh sources" }));
      await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
      expect(sources.listWorkerAccounts).toHaveBeenCalledTimes(1);
      await userEvent.click(entry);
      expect(await screen.findByRole("dialog", { name: "Worker accounts" })).toBeInTheDocument();
      // The dialog reads its own page.
      await waitFor(() =>
        expect(sources.listWorkerAccounts).toHaveBeenLastCalledWith(
          "acme",
          "docs",
          { limit: 20, after: null },
          expect.anything(),
        ),
      );
      panel.remove();
    });

    // Fails when a repository card's list, which is no collection's Sources section, pays
    // for the read: an opened card reads its sources once and nothing else.
    it("a list outside the Library asks for no worker account", async () => {
      sources.listKnowledgeSources.mockResolvedValue(LISTED);
      sources.listWorkerAccounts.mockResolvedValue({ status: "ok", profiles: [] });
      render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
      await screen.findByRole("button", { name: "design-docs" });
      await act(async () => {
        await sources.listKnowledgeSources.mock.results[0]?.value;
      });
      expect(sources.listWorkerAccounts).not.toHaveBeenCalled();
      expect(screen.queryByRole("button", { name: "Worker accounts" })).toBeNull();
    });

    // Fails when a Library load pays for the probe: its closed section draws no entry.
    it("the Library's closed section asks for no worker account until it is opened", async () => {
      sources.listKnowledgeSources.mockResolvedValue(LISTED);
      sources.listWorkerAccounts.mockResolvedValue({ status: "ok", profiles: [] });
      history.replaceState(null, "", "/documents");
      const panel = section();
      const toggle = await screen.findByRole("button", { name: "Sources (1)" });
      expect(sources.listWorkerAccounts).not.toHaveBeenCalled();
      await userEvent.click(toggle);
      expect(await within(panel).findByRole("button", { name: "Worker accounts" })).toBeInTheDocument();
      expect(sources.listWorkerAccounts).toHaveBeenCalledTimes(1);
      panel.remove();
    });

    // Fails when a section opened while the session has ended asks for the accounts, which
    // the server refuses, or keeps the entry hidden once the person has signed in again.
    it("a section opened after the session ended asks for the accounts once signed in again", async () => {
      sources.listKnowledgeSources.mockResolvedValue(LISTED);
      sources.listWorkerAccounts.mockImplementation(() =>
        useStore.getState().sessionExpired
          ? Promise.reject(new ApiError({ status: 401, code: "UNAUTHENTICATED", message: "session ended" }))
          : Promise.resolve({ status: "ok", profiles: [] }),
      );
      history.replaceState(null, "", "/documents");
      const panel = section();
      const toggle = await screen.findByRole("button", { name: "Sources (1)" });
      act(() => useStore.setState({ sessionExpired: true }));
      await userEvent.click(toggle);
      await within(panel).findByRole("button", { name: "design-docs" });
      expect(sources.listWorkerAccounts).not.toHaveBeenCalled();
      act(() => useStore.setState({ sessionExpired: false }));
      expect(await within(panel).findByRole("button", { name: "Worker accounts" })).toBeInTheDocument();
      expect(sources.listWorkerAccounts).toHaveBeenCalledTimes(1);
      panel.remove();
    });

    // Fails when a person who opens the address the accounts list answers finds no section
    // on a place with no source yet: an account is connected before the place's first
    // worker source exists.
    it("an empty place opened by its address shows the section once the accounts answer", async () => {
      useStore.setState({ whoami: { authenticated: true, subject: "rae", org: "acme", roles: ["viewer"] } });
      sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [] });
      sources.listWorkerAccounts.mockResolvedValue({ status: "ok", profiles: [] });
      history.replaceState(null, "", "/documents?namespace=docs&sources=open");
      const panel = section();
      expect(await within(panel).findByRole("button", { name: "Worker accounts" })).toBeInTheDocument();
      expect(screen.getByRole("button", { name: "Sources" })).toHaveAttribute("aria-expanded", "true");
      panel.remove();
    });

    // Fails when an empty place a reader cannot add to offers a toggle that opens nothing,
    // asks for the accounts while its section is closed, or hides a panel its address
    // opened.
    it.each([
      ["/documents?namespace=docs&sources=open", 1],
      ["/documents?namespace=docs", 0],
    ])(
      "an empty place offers no toggle when the accounts are refused or its section is closed: %s",
      async (address, asked) => {
        useStore.setState({ whoami: { authenticated: true, subject: "rae", org: "acme", roles: ["viewer"] } });
        sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [] });
        sources.listWorkerAccounts.mockResolvedValue({ status: "unavailable" });
        history.replaceState(null, "", address);
        const panel = section();
        await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalled());
        await act(async () => {
          await sources.listKnowledgeSources.mock.results[0]?.value;
        });
        await waitFor(() => expect(sources.listWorkerAccounts).toHaveBeenCalledTimes(asked));
        await act(async () => {
          await sources.listWorkerAccounts.mock.results[0]?.value;
        });
        expect(screen.queryByRole("button", { name: /^Sources/ })).toBeNull();
        // An open panel shows the list's own empty line.
        if (asked)
          expect(panel).toHaveTextContent("No document sources. The repository's writers and admins add them.");
        else expect(panel).toBeEmptyDOMElement();
        panel.remove();
      },
    );

    // Fails when a person who returns from a connection to a place with no source yet is
    // told nothing of how it ended, because the accounts were refused or unavailable or
    // their read failed; or when saying it costs a second read of the accounts.
    it.each([
      ["denied", "connected", "Your account is connected.", () => Promise.resolve({ status: "denied" }), {}, false],
      [
        "unavailable",
        "declined",
        "You declined; nothing was connected.",
        () => Promise.resolve({ status: "unavailable" }),
        {},
        false,
      ],
      ["failing", "unavailable", "The account could not be connected.", () => Promise.reject(failure()), {}, false],
      // A place that takes no new source, opened by its admin.
      [
        "absent, on a place that takes no source",
        "connected",
        "Your account is connected.",
        () => Promise.reject(new ApiError({ status: 404 })),
        { accepts_sources: false },
        true,
      ],
    ])(
      "an empty place says how a connection ended whatever the accounts answer: %s",
      async (_name, word, sentence, answer, listed, manageable) => {
        useStore.setState({ whoami: { authenticated: true, subject: "rae", org: "acme", roles: ["viewer"] } });
        sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [], ...listed });
        sources.listWorkerAccounts.mockImplementation(answer);
        history.replaceState(null, "", `/documents?namespace=docs&sources=open&worker_account=${word}`);
        const panel = section(manageable);
        const said = await within(panel).findByText(sentence);
        expect(said.closest('[role="status"]')).not.toBeNull();
        await waitFor(() => expect(sources.listWorkerAccounts).toHaveBeenCalledTimes(1));
        await act(async () => {
          await sources.listWorkerAccounts.mock.results[0]?.value.catch(() => {});
        });
        expect(within(panel).getByText(sentence)).toBeInTheDocument();
        expect(screen.getByRole("button", { name: "Sources" })).toHaveAttribute("aria-expanded", "true");
        expect(screen.queryByRole("button", { name: "Worker accounts" })).toBeNull();
        expect(sources.listWorkerAccounts).toHaveBeenCalledTimes(1);
        expect(window.location.search).toBe("?namespace=docs&sources=open");
        panel.remove();
      },
    );

    // Fails when the key leaves the address before its sentence is on the page: a reader
    // whose list read failed is shown no toggle, and the reload would say nothing.
    it("the returned answer stays in the address until its sentence is on the page", async () => {
      sources.listKnowledgeSources.mockRejectedValue(failure());
      history.replaceState(null, "", "/documents?namespace=docs&worker_account=connected");
      let panel = section();
      await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(1));
      await act(async () => {
        await sources.listKnowledgeSources.mock.results[0]?.value.catch(() => {});
      });
      expect(panel).toBeEmptyDOMElement();
      expect(window.location.search).toBe("?namespace=docs&worker_account=connected");
      panel.remove();
      cleanup();

      sources.listKnowledgeSources.mockResolvedValue(LISTED);
      history.replaceState(null, "", "/documents?namespace=docs&sources=open&worker_account=connected");
      panel = section();
      expect(await within(panel).findByText("Your account is connected.")).toBeInTheDocument();
      expect(window.location.search).toBe("?namespace=docs&sources=open");
      panel.remove();
    });

    // Fails when the answer a connection returned with is not said, is said again on the
    // next mount or after a reload, or its key stays in the address.
    it.each([
      ["connected", "Your account is connected."],
      ["declined", "You declined; nothing was connected."],
      ["unavailable", "The account could not be connected."],
    ])("the section words a returned answer once and removes it from the address: %s", async (word, sentence) => {
      sources.listKnowledgeSources.mockResolvedValue(LISTED);
      history.replaceState(null, "", `/documents?namespace=docs&sources=open&worker_account=${word}`);
      let panel = section();
      const said = await within(panel).findByText(sentence);
      expect(said.closest('[role="status"]')).not.toBeNull();
      expect(window.location.search).toBe("?namespace=docs&sources=open");
      panel.remove();
      cleanup();

      panel = section();
      expect(await within(panel).findByRole("button", { name: "design-docs" })).toBeInTheDocument();
      expect(within(panel).queryByText(sentence)).toBeNull();
      panel.remove();
    });

    it("another value of the returned answer says nothing and leaves the address", async () => {
      sources.listKnowledgeSources.mockResolvedValue(LISTED);
      history.replaceState(null, "", "/documents?namespace=docs&sources=open&worker_account=expired");
      const panel = section();
      expect(await within(panel).findByRole("button", { name: "design-docs" })).toBeInTheDocument();
      expect(within(panel).queryByRole("status")).toBeNull();
      expect(window.location.search).toBe("?namespace=docs&sources=open");
      panel.remove();
    });

    // Fails when a connected account offers a registration the server refuses the caller,
    // or withholds it from a caller this section lets add a source.
    it.each([
      [true, 1],
      [false, 0],
    ])("a connected account offers Add a source where the section does: %s", async (manageable, offered) => {
      sources.listKnowledgeSources.mockResolvedValue(LISTED);
      sources.listWorkerAccounts.mockResolvedValue({
        status: "ok",
        profiles: [
          {
            worker_id: "6f1c9a52-3d0e-4c1b-9a7e-2b8f4d5e6a10",
            profile_digest: "c3".repeat(32),
            approved_modes: ["live"],
            approved_team_access: false,
            authorization: "person",
            account_linked: true,
            connection_id: "9a1b2c3d-4e5f-4a6b-8c7d-0e1f2a3b4c5d",
            connection_generation: "1",
          },
        ],
      });
      history.replaceState(null, "", "/documents?namespace=docs&sources=open");
      const panel = section(manageable);
      await userEvent.click(await within(panel).findByRole("button", { name: "Worker accounts" }));
      const dialog = await screen.findByRole("dialog", { name: "Worker accounts" });
      expect(await within(dialog).findByRole("button", { name: "Disconnect" })).toBeInTheDocument();
      expect(within(dialog).queryAllByRole("button", { name: "Add a source" })).toHaveLength(offered);
      panel.remove();
    });

    // Fails when the sentence goes with the list that first read it: the list starts again
    // when the caller's role arrives, after the key left the address.
    it("the returned answer outlives the caller's role arriving", async () => {
      sources.listKnowledgeSources.mockResolvedValue(LISTED);
      history.replaceState(null, "", "/documents?namespace=docs&sources=open&worker_account=connected");
      const panel = document.createElement("div");
      document.body.append(panel);
      const list = (manageable: boolean) => (
        <SourcesList
          org="acme"
          namespace="docs"
          place={place}
          manageable={manageable}
          section="Sources"
          panel={panel}
        />
      );
      const view = render(list(false));
      view.rerender(list(true));
      expect(await within(panel).findByText("Your account is connected.")).toBeInTheDocument();
      expect(window.location.search).toBe("?namespace=docs&sources=open");
      panel.remove();
    });
  });

  it("a server that sends no withheld field shows no mark and no line", async () => {
    for (const copy_counts of [NO_COUNTS, undefined]) {
      sources.listKnowledgeSources.mockResolvedValue({
        enabled: true,
        sources: [{ ...ASSIGNED, sync: { ...ASSIGNED.sync, status: "ok", verified_at: "2026-03-02T09:00:00+00:00" } }],
        copy_counts,
      });
      const panel = section();
      const toggle = await screen.findByRole("button", { name: "Sources (1)" });
      await userEvent.click(toggle);
      const row = (await within(panel).findByRole("button", { name: "design-docs" })).closest("li")!;
      expect(within(row).getByText("Synced")).toBeInTheDocument();
      expect(panel).not.toHaveTextContent(/withheld/i);
      panel.remove();
      cleanup();
      history.replaceState(null, "", "/");
    }
  });

  describe("a held retirement", () => {
    // An assigned source whose last full listing no longer named 12 of its 40 copies.
    const HELD = {
      ...ASSIGNED_NOTES.sync,
      status: "ok",
      absent_held: 12,
      copies: 40,
      last_full_at: "2026-03-01T12:30:00+00:00",
    };
    const HELD_LINE =
      "12 of 40 documents are no longer listed at the source. Loom kept them, because a listing that drops this many at once is not trusted. They stay searchable until a full sync lists them again or someone accepts the loss.";
    const ONLY = "Only sa:host-control, who assigned this source, or a platform administrator can accept the loss.";
    const labels = (menu: HTMLElement) =>
      within(menu)
        .getAllByRole("menuitem")
        .map((item) => item.textContent);

    /** The subject that assigned `notes` opens the dialog from its row. */
    async function openDialog() {
      writer();
      render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
      await userEvent.click(await screen.findByRole("button", { name: "Actions for notes" }));
      const menu = await screen.findByRole("menu", { name: "Actions for notes" });
      await userEvent.click(within(menu).getByRole("menuitem", { name: "Accept the loss…" }));
      return screen.findByRole("dialog", { name: "Accept the loss of 12 documents?" });
    }

    // Fails when a source that holds a retirement reads "Synced", says nothing of the
    // copies it keeps or says it twice, when a failed turn's reason or badge hides the held
    // line, or when a source that holds nothing says a retirement is held.
    it("a held source's row names what is held under its badge", async () => {
      sources.listKnowledgeSources.mockResolvedValue({
        enabled: true,
        sources: [
          { ...ASSIGNED_NOTES, name: "held-notes", sync: HELD },
          { ...ASSIGNED_NOTES, name: "failed-notes", sync: { ...HELD, status: "failed", reason: "timeout" } },
          { ...ASSIGNED_NOTES, name: "settled-notes", sync: { ...HELD, absent_held: 0, copies: 0 } },
          { ...ASSIGNED_NOTES, name: "older-server-notes" },
        ],
      });
      render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
      const row = (await screen.findByRole("button", { name: "held-notes" })).closest("li")!;
      expect(within(row).getByText("Retirement held")).toBeInTheDocument();
      expect(within(row).queryByText("Synced")).toBeNull();
      expect(within(row).getAllByText(HELD_LINE)).toHaveLength(1);
      const failed = screen.getByRole("button", { name: "failed-notes" }).closest("li")!;
      expect(within(failed).getByText("Sync failed")).toBeInTheDocument();
      const reason = within(failed).getByText("The source took too long to answer. Retried by itself.");
      const held = within(failed).getByText(HELD_LINE);
      expect(reason.compareDocumentPosition(held) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
      for (const name of ["settled-notes", "older-server-notes"]) {
        const other = screen.getByRole("button", { name }).closest("li")!;
        expect(within(other).getByText("Synced")).toBeInTheDocument();
        expect(other).not.toHaveTextContent(/no longer listed|Retirement held/);
      }
    });

    // Fails when the Library's Sources button says nothing while a source holds a
    // retirement, counts a source whose row draws no held line, or drops the withheld
    // mark beside it.
    it("the toggle counts the sources that hold a retirement", async () => {
      sources.listKnowledgeSources.mockResolvedValue({
        enabled: true,
        sources: [ASSIGNED_NOTES, ASSIGNED_HANDBOOK, { ...ASSIGNED_NOTES, name: "wiki" }],
        copy_counts: NO_COUNTS,
      });
      let panel = section();
      const plain = await screen.findByRole("button", { name: "Sources (3)" });
      const icons = plain.querySelectorAll("svg").length;
      panel.remove();
      cleanup();

      sources.listKnowledgeSources.mockResolvedValue({
        enabled: true,
        sources: [
          { ...ASSIGNED_NOTES, sync: HELD },
          { ...ASSIGNED_HANDBOOK, sync: HELD },
          // A source worker's registration draws no held line, whatever its entry carries.
          { ...REGISTERED, sync: HELD },
        ],
        copy_counts: NO_COUNTS,
      });
      panel = section();
      const marked = await screen.findByRole("button", { name: "Sources (3): 2 hold a retirement" });
      expect(marked).toHaveTextContent("Sources (3)");
      expect(marked.querySelectorAll("svg")).toHaveLength(icons + 1);
      await userEvent.hover(marked);
      expect(await screen.findByRole("tooltip")).toHaveTextContent("Sources (3): 2 hold a retirement");
      panel.remove();
      cleanup();

      sources.listKnowledgeSources.mockResolvedValue({
        enabled: true,
        sources: [
          { ...ASSIGNED_NOTES, sync: HELD },
          { ...ASSIGNED_HANDBOOK, sync: WITHHELD },
        ],
        copy_counts: { ...NO_COUNTS, withheld_sources: 1 },
      });
      panel = section();
      expect(
        await screen.findByRole("button", {
          name: "Sources (2): 1 source has withheld copies, 1 holds a retirement",
        }),
      ).toBeInTheDocument();
      panel.remove();
    });

    // Fails when a source that holds nothing offers the item, when a caller the server
    // refuses can choose it, or when the menu does not say who can.
    it("Accept the loss is listed only while a retirement is held, with its reason for a caller who cannot use it", async () => {
      writer();
      sources.listKnowledgeSources.mockResolvedValue({
        enabled: true,
        sources: [{ ...ASSIGNED_NOTES, sync: HELD }, ASSIGNED_HANDBOOK],
      });
      render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
      await userEvent.click(await screen.findByRole("button", { name: "Actions for handbook" }));
      expect(labels(await screen.findByRole("menu", { name: "Actions for handbook" }))).toEqual(["Sync now"]);
      await userEvent.keyboard("{Escape}");
      await waitFor(() => expect(screen.queryByRole("menu")).toBeNull());
      await userEvent.click(screen.getByRole("button", { name: "Actions for notes" }));
      const menu = await screen.findByRole("menu", { name: "Actions for notes" });
      expect(labels(menu)).toEqual(["Sync now", "Accept the loss…"]);
      const item = within(menu).getByRole("menuitem", { name: "Accept the loss…" });
      expect(item).toHaveAttribute("aria-disabled", "true");
      expect(within(menu).getByRole("menuitem", { name: "Sync now" })).not.toHaveAttribute("aria-disabled");
      expect(within(menu).getByText(ONLY)).toBeInTheDocument();
      await userEvent.click(item);
      expect(screen.queryByRole("dialog")).toBeNull();
      expect(sources.syncKnowledgeSourceNow).not.toHaveBeenCalled();
    });

    // Fails when a reader, who is offered nothing else on the row, cannot learn from it
    // who accepts the loss.
    it("a reader's row lists the item alone, with its reason", async () => {
      useStore.setState({ whoami: { authenticated: true, subject: "rae", org: "acme", roles: ["viewer"] } });
      sources.listKnowledgeSources.mockResolvedValue({
        enabled: true,
        sources: [{ ...ASSIGNED_NOTES, sync: HELD }, ASSIGNED_HANDBOOK],
      });
      render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
      await userEvent.click(await screen.findByRole("button", { name: "Actions for notes" }));
      const menu = await screen.findByRole("menu", { name: "Actions for notes" });
      expect(labels(menu)).toEqual(["Accept the loss…"]);
      expect(within(menu).getByRole("menuitem", { name: "Accept the loss…" })).toHaveAttribute("aria-disabled", "true");
      expect(within(menu).getByText(ONLY)).toBeInTheDocument();
      expect(screen.queryByRole("button", { name: "Actions for handbook" })).toBeNull();
    });

    // Fails when the acceptance is sent without the full listing or the flag, names other
    // counts than the row's, words the answer's `kept`, or leaves the row unread.
    it("the subject that assigned a source accepts the loss", async () => {
      const held = { ...MY_NOTES, sync: HELD };
      sources.listKnowledgeSources.mockResolvedValueOnce({ enabled: true, sources: [held] }).mockResolvedValue({
        enabled: true,
        sources: [{ ...held, sync: { ...HELD, requested_at: "2026-03-02T09:00:00Z" } }],
      });
      sources.syncKnowledgeSourceNow.mockResolvedValue({ name: "notes", enabled: true, copies: "kept" });
      writer();
      render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
      await userEvent.click(await screen.findByRole("button", { name: "Actions for notes" }));
      const menu = await screen.findByRole("menu", { name: "Actions for notes" });
      expect(labels(menu)).toEqual(["Pause", "Sync now", "Accept the loss…", "Retire"]);
      const item = within(menu).getByRole("menuitem", { name: "Accept the loss…" });
      expect(item).not.toHaveAttribute("aria-disabled");
      await userEvent.click(item);
      const dialog = await screen.findByRole("dialog", { name: "Accept the loss of 12 documents?" });
      expect(
        within(dialog).getByText(
          "The last full listing of notes no longer names 12 of its 40 documents. Accepting requests a full sync that retires every copy the source no longer lists. Retired copies leave search. If the source lists a document again, a later sync imports it again.",
        ),
      ).toBeInTheDocument();
      expect(sources.syncKnowledgeSourceNow).not.toHaveBeenCalled();
      await userEvent.click(within(dialog).getByRole("button", { name: "Accept and sync" }));
      await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
      expect(sources.syncKnowledgeSourceNow).toHaveBeenCalledTimes(1);
      expect(sources.syncKnowledgeSourceNow).toHaveBeenCalledWith(
        { org: "acme", namespace: "docs" },
        "notes",
        true,
        true,
      );
      expect(toast).toHaveBeenCalledTimes(1);
      // The answer's `kept` is true only until the turn runs: the toast does not word it.
      expect(toast).toHaveBeenCalledWith(
        "Full sync requested for notes. Copies the source no longer lists are retired when it runs.",
        "ok",
      );
      // The focus returns to the row's menu button in a browser (the connected-source
      // Playwright spec): jsdom gives the dialog no opener to return it to.
      await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
    });

    // Fails when a refusal closes the dialog, is reported as a request, or does not say
    // who the server takes the acceptance from.
    it("a refusal keeps the dialog open and says who can accept", async () => {
      sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [{ ...MY_NOTES, sync: HELD }] });
      sources.syncKnowledgeSourceNow.mockRejectedValue(
        new ApiError({ status: 403, code: "SOURCE_MANAGED_BY_REGISTRANT", message: "managed by its registrant" }),
      );
      const dialog = await openDialog();
      await userEvent.click(within(dialog).getByRole("button", { name: "Accept and sync" }));
      expect(await within(dialog).findByRole("alert")).toHaveTextContent(
        "Only alice, who assigned this source, or a platform administrator can accept the loss. Nothing was changed.",
      );
      expect(screen.getByRole("dialog", { name: "Accept the loss of 12 documents?" })).toBeInTheDocument();
      expect(toast).not.toHaveBeenCalled();
      expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(1);
    });

    // Fails when a refusal that recorded nothing leaves the person unsure, or when a
    // failure that may have recorded the request claims that nothing changed.
    it("a refusal says nothing was changed, and a failure that may have landed does not", async () => {
      sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [{ ...MY_NOTES, sync: HELD }] });
      sources.syncKnowledgeSourceNow
        .mockRejectedValueOnce(new ApiError({ status: 409, code: "SOURCE_PAUSED" }))
        .mockRejectedValueOnce(failure());
      const dialog = await openDialog();
      const accept = within(dialog).getByRole("button", { name: "Accept and sync" });
      await userEvent.click(accept);
      expect(await within(dialog).findByRole("alert")).toHaveTextContent(
        /^Paused: resume it first\. Nothing was changed\.$/,
      );
      await userEvent.click(accept);
      await waitFor(() => expect(within(dialog).getByRole("alert")).toHaveTextContent("the store did not answer"));
      expect(within(dialog).getByRole("alert")).toHaveTextContent("It may have been saved; check before trying again.");
      expect(within(dialog).getByRole("alert")).not.toHaveTextContent("Nothing was changed.");
      expect(screen.getByRole("dialog", { name: "Accept the loss of 12 documents?" })).toBeInTheDocument();
      expect(sources.syncKnowledgeSourceNow).toHaveBeenCalledTimes(2);
      expect(toast).not.toHaveBeenCalled();
      expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(1);
    });

    // Fails when a server that did not read the flag is reported as having accepted the
    // loss, or when the row does not show the full request that server recorded.
    it("an answer that ignored accept_absent says the server is a release behind", async () => {
      sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [{ ...MY_NOTES, sync: HELD }] });
      sources.syncKnowledgeSourceNow.mockResolvedValue({
        name: "notes",
        enabled: true,
        copies: "kept",
        ignored_args: ["accept_absent"],
      });
      const dialog = await openDialog();
      await userEvent.click(within(dialog).getByRole("button", { name: "Accept and sync" }));
      expect(await within(dialog).findByRole("alert")).toHaveTextContent(
        "This server is a release behind: it requested a full sync and did not accept the loss. Try again after the upgrade.",
      );
      expect(toast).not.toHaveBeenCalled();
      await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
      expect(screen.getByRole("dialog", { name: "Accept the loss of 12 documents?" })).toBeInTheDocument();
      // The buttons stay: a press after the upgrade sends the acceptance again.
      expect(within(dialog).getByRole("button", { name: "Accept and sync" })).toBeEnabled();
    });
  });

  it("offers a reader no action on an assigned source", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "rae", org: "acme", roles: ["viewer"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        {
          ...LISTED.sources[0]!,
          kind: "mcp",
          credential_mode: "worker",
          items: [{ id: "page-1" }],
          worker_subject: "sa:fleet:scout",
          managed_by: "sa:host-control",
        },
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    const row = (await screen.findByRole("button", { name: "design-docs" })).closest("li")!;
    expect(within(row).getByText("Synced")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Actions for design-docs" })).not.toBeInTheDocument();
  });

  it("keeps a worker row that names no manager as an unassigned worker source", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [{ ...LISTED.sources[0]!, kind: "mcp", credential_mode: "worker", worker_subject: "", managed_by: "" }],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    expect(await screen.findByText("Sync state is not shown for worker sources")).toBeInTheDocument();
    expect(screen.queryByText(/Synced by/)).not.toBeInTheDocument();
  });

  it("offers a writer no Add where the deployment turned self-service off", async () => {
    writer();
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, self_service: false, sources: [] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    expect(await screen.findByText("Adding document sources is turned off on this deployment.")).toBeVisible();
    expect(screen.queryByRole("button", { name: "Add a source" })).toBeNull();
  });

  it("keeps a writer's own connected source manageable while self-service is off", async () => {
    writer();
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      self_service: false,
      sources: [connectedSource("own-files", "alice")],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for own-files" }));
    const menu = await screen.findByRole("menu", { name: "Actions for own-files" });
    expect(
      within(menu)
        .getAllByRole("menuitem")
        .map((item) => item.textContent),
    ).toEqual(["Check", "Edit items", "Manage connection", "Sync now", "Retire"]);
    expect(screen.queryByRole("button", { name: "Add a source" })).toBeNull();
  });

  it("keeps refresh focused and rows visible while ignoring repeated presses until the read settles", async () => {
    let finish!: (value: KnowledgeSourceList) => void;
    sources.listKnowledgeSources
      .mockResolvedValueOnce(LISTED)
      .mockImplementationOnce(
        () =>
          new Promise<KnowledgeSourceList>((resolve) => {
            finish = resolve;
          }),
      )
      .mockResolvedValueOnce(LISTED);
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const refresh = await screen.findByRole("button", { name: "Refresh sources" });
    await userEvent.click(refresh);
    expect(refresh).toHaveFocus();
    expect(refresh).toHaveAttribute("aria-busy", "true");
    expect(refresh).toBeEnabled();
    expect(screen.getByRole("list", { name: "Document sources" })).toHaveAttribute("aria-busy", "true");
    expect(screen.getByRole("button", { name: "design-docs" })).toBeInTheDocument();
    await userEvent.click(refresh);
    expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2);
    await act(async () => {
      finish(LISTED);
    });
    expect(refresh).not.toHaveAttribute("aria-busy");
    expect(screen.getByRole("list", { name: "Document sources" })).not.toHaveAttribute("aria-busy");
    expect(refresh).toHaveFocus();
    await userEvent.click(refresh);
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(3));
  });

  it("clears refresh busy state after a failed read and allows recovery", async () => {
    let fail!: (error: unknown) => void;
    sources.listKnowledgeSources
      .mockResolvedValueOnce(LISTED)
      .mockImplementationOnce(
        () =>
          new Promise<KnowledgeSourceList>((_resolve, reject) => {
            fail = reject;
          }),
      )
      .mockResolvedValueOnce(LISTED);
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Refresh sources" }));
    expect(screen.getByRole("button", { name: "Refresh sources" })).toHaveAttribute("aria-busy", "true");
    await act(async () => {
      fail(failure());
    });
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("the store did not answer");
    await userEvent.click(within(alert).getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("button", { name: "Refresh sources" })).not.toHaveAttribute("aria-busy");
    expect(screen.getByRole("list", { name: "Document sources" })).not.toHaveAttribute("aria-busy");
    expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(3);
  });

  it("uses server-proven ownership when the signed-in subject is an alias", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice-alias", org: "acme", roles: ["writer"] } });
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [connectedSource("own-alias", "alice")] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for own-alias" }));
    expect(await screen.findByRole("menuitem", { name: "Manage connection" })).toBeInTheDocument();
    expect(screen.getByRole("menuitem", { name: "Sync now" })).toBeInTheDocument();
    expect(screen.getByRole("menuitem", { name: "Edit items" })).toBeInTheDocument();
  });

  it("discards the prior caller's ownership projection and reloads after a sign-in change", async () => {
    writer();
    sources.listKnowledgeSources.mockResolvedValueOnce({
      enabled: true,
      sources: [connectedSource("private-selection", "alice")],
    });
    let finish!: (value: KnowledgeSourceList) => void;
    sources.listKnowledgeSources.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          finish = resolve;
        }),
    );
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    await screen.findByRole("button", { name: "Actions for private-selection" });
    await act(async () => {
      useStore.setState({ whoami: { authenticated: true, subject: "bob", org: "acme", roles: ["writer"] } });
    });
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
    expect(screen.queryByRole("button", { name: "private-selection" })).not.toBeInTheDocument();
    await act(async () => {
      finish({
        enabled: true,
        sources: [{ ...connectedSource("private-selection", "alice"), owned_by_caller: false }],
      });
    });
    await screen.findByRole("button", { name: "private-selection" });
    expect(screen.queryByRole("button", { name: "Actions for private-selection" })).not.toBeInTheDocument();
  });

  it("offers no push notifications on a connected or mirrored source", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [connectedSource("own-files", "alice"), { ...LISTED.sources[0]!, name: "mirrored", access: "mirrored" }],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable connectedManageable />);
    for (const name of ["own-files", "mirrored"]) {
      await userEvent.click(await screen.findByRole("button", { name: `Actions for ${name}` }));
      const menu = await screen.findByRole("menu", { name: `Actions for ${name}` });
      expect(within(menu).queryByRole("menuitem", { name: "Push notifications" })).toBeNull();
      await userEvent.keyboard("{Escape}");
    }
  });

  it("says an admin's check of another person's source reads only the connection", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [connectedSource("another-owner", "bob")],
    });
    sources.checkKnowledgeSource.mockResolvedValue({
      name: "another-owner",
      reachable: true,
      summary: "the connected credential was accepted",
      checked_at: "2026-01-01T00:00:00Z",
      documents: 0,
      more: false,
      sample: [],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable connectedManageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for another-owner" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Check" }));
    expect(
      await screen.findByText("The owner's connection was accepted. Only the owner's own check reads their items."),
    ).toBeVisible();
    expect(screen.queryByText(/Access checked for 0/)).toBeNull();
  });

  const CONNECTED_BY = "Connected by bob, who sees its sync state. Ask them to reconnect it if results are missing.";

  it("an administrator reads who connected a source on its card", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    // The server names the owner to the place's administrators and withholds the rest.
    const hidden = { ...connectedSource("another-owner", "bob"), sync: { ...LISTED.sources[0]!.sync, status: "" } };
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [hidden] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable connectedManageable />);
    const row = (await screen.findByRole("button", { name: "another-owner" })).closest("li");
    expect(row).toHaveTextContent(CONNECTED_BY);
    expect(screen.queryByText("Sync state is not available to you")).toBeNull();
    // Synced privately, not never synced.
    expect(screen.queryByText("Never synced")).toBeNull();
  });

  it("a reader reads neither", async () => {
    writer();
    // The answer of a reader who is no administrator, and of an older server: no owner.
    const hidden = {
      ...connectedSource("another-owner", "bob"),
      owner_subject: "",
      sync: { ...LISTED.sources[0]!.sync, status: "" },
    };
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [hidden] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    expect(await screen.findByText("Sync state is not available to you")).toBeVisible();
    expect(screen.queryByText(/Connected by/)).toBeNull();
    expect(screen.queryByText("bob")).toBeNull();
    expect(screen.queryByText("Never synced")).toBeNull();
  });

  it("keeps the worker line for a worker source whose answer names an owner", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    const worker = { ...connectedSource("worker-pages", "bob"), kind: "mcp", credential_mode: "worker" };
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [worker] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable connectedManageable />);
    expect(await screen.findByText("Sync state is not shown for worker sources")).toBeVisible();
    expect(screen.queryByText(/Connected by/)).toBeNull();
  });

  it("keeps an owner's own actions when the server withholds the source's details", async () => {
    writer();
    const own = { ...connectedSource("own-files", "alice"), items: [] };
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [own] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for own-files" }));
    const menu = await screen.findByRole("menu", { name: "Actions for own-files" });
    expect(
      within(menu)
        .getAllByRole("menuitem")
        .map((item) => item.textContent),
    ).toEqual(["Check", "Manage connection", "Sync now", "Retire"]);
    expect(screen.getByText("Your access to this source could not be verified")).toBeVisible();
  });

  it("lets an admin only check, sync or retire another person's connected source", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [connectedSource("another-owner", "bob")],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable connectedManageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for another-owner" }));
    const menu = await screen.findByRole("menu", { name: "Actions for another-owner" });
    expect(
      within(menu)
        .getAllByRole("menuitem")
        .map((item) => item.textContent),
    ).toEqual(["Check", "Sync now", "Held values…", "Privacy and retention…", "Retire"]);
  });

  // Fails when the declared rate of a connected source, which paces its owner's account
  // connection in every namespace, is offered to an admin who does not own it.
  it("offers Rate… on a connected source only to its owner", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [connectedSource("own-files", "alice"), connectedSource("another-owner", "bob")],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable connectedManageable />);
    const labels = async (name: string) => {
      await userEvent.click(await screen.findByRole("button", { name: `Actions for ${name}` }));
      const menu = await screen.findByRole("menu", { name: `Actions for ${name}` });
      const found = within(menu)
        .getAllByRole("menuitem")
        .map((item) => item.textContent);
      await userEvent.keyboard("{Escape}");
      return found;
    };
    expect(await labels("own-files")).toContain("Rate…");
    expect(await labels("another-owner")).not.toContain("Rate…");
  });

  // Fails when a reader who administers nothing sees a Rate column, or when an admin's
  // paused row names another instant than the one the server sent.
  it("shows an admin the Rate column, a pause's end at the instant the server named", async () => {
    // An hour ahead, to the second, as the server writes it: a pause whose end has passed
    // is not shown.
    const until = new Date(Date.now() + 3_600_000).toISOString().replace(/\.\d+Z$/, "+00:00");
    const rate = {
      state: "paused",
      declared_rps: 2,
      learned_rps: null,
      rate_rps: 2,
      paused_until: until,
      rate_limited_24h: 1,
    };
    const paused = {
      ...LISTED.sources[0]!,
      rate,
      sync: { ...LISTED.sources[0]!.sync, status: "rate_limited", paused_until: until },
    };
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [paused] });
    const { unmount } = render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const label = await screen.findByText("Rate", { selector: "dt" });
    const value = must(label.nextElementSibling as HTMLElement | null, "the Rate value");
    expect(value).toHaveTextContent(`Paused until`);
    expect(value).toHaveTextContent(listTimeTitle(until));
    expect(must(value.querySelector("time"), "the pause's time")).toHaveAttribute(
      "datetime",
      new Date(until).toISOString(),
    );
    expect(screen.getByText(new RegExp(`continues at ${listTimeTitle(until)}`))).toBeInTheDocument();
    unmount();
    writer();
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    expect(await screen.findByRole("button", { name: "design-docs" })).toBeInTheDocument();
    expect(screen.queryByText("Rate", { selector: "dt" })).toBeNull();
  });

  it("gives a writer no mutation controls for another owner's connection or an admin's shared source", async () => {
    writer();
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [connectedSource("another-owner", "bob"), LISTED.sources[0]!],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    expect(await screen.findByRole("button", { name: "another-owner" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "design-docs" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /^Actions for/ })).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Add a source" })).toBeEnabled();
  });

  it("keeps connected source actions unavailable while the caller and owner are unknown", async () => {
    useStore.setState({ whoami: null });
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [connectedSource("owner-unknown")] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    expect(await screen.findByRole("button", { name: "owner-unknown" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Actions for owner-unknown" })).not.toBeInTheDocument();
  });

  it("lets the owner check, sync and retire a connection and recover consent without a credential form", async () => {
    writer();
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        {
          ...connectedSource("own-pages", "alice"),
          kind: "notion",
          sync: { ...LISTED.sources[0]!.sync, status: "credential_invalid", error: "Consent expired" },
        },
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for own-pages" }));
    const menu = await screen.findByRole("menu", { name: "Actions for own-pages" });
    expect(within(menu).getByRole("menuitem", { name: "Check" })).toBeInTheDocument();
    expect(within(menu).getByRole("menuitem", { name: "Sync now" })).toBeInTheDocument();
    expect(within(menu).getByRole("menuitem", { name: "Retire" })).toBeInTheDocument();
    expect(within(menu).queryByRole("menuitem", { name: "Rotate credential" })).not.toBeInTheDocument();
    expect(within(menu).queryByRole("menuitem", { name: "Push notifications" })).not.toBeInTheDocument();
    await userEvent.click(within(menu).getByRole("menuitem", { name: "Manage connection" }));
    await waitFor(() => expect(screen.getByRole("link", { name: /Manage your connection/ })).toHaveFocus());
    expect(await screen.findByRole("link", { name: /Manage your connection/ })).toHaveAttribute(
      "href",
      "/settings/connected-accounts?kind=notion",
    );
    expect(
      screen.getByText(
        "Reconnecting replaces your connection and retires the sources that use it, with their imported copies: add them again afterwards.",
      ),
    ).toBeInTheDocument();
    expect(screen.queryByLabelText(/password|integration token|service account key/i)).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Refresh sources" }));
    await waitFor(() => expect(screen.queryByRole("link", { name: /Manage your connection/ })).toBeNull());
  });

  it.each(["connected", "shared"] as const)("uses stored mirrored policy for %s source retirement", async (mode) => {
    writer();
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        {
          ...connectedSource("own-pages", "alice"),
          credential_mode: mode,
          access: "mirrored",
        },
      ],
    });
    render(
      <SourcesList org="acme" namespace="docs" place={place} manageable={mode === "shared"} connectedManageable />,
    );
    await userEvent.click(await screen.findByRole("button", { name: "Actions for own-pages" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Retire" }));
    expect(await screen.findByText(/Mirrored copies are always queued for retirement/)).toBeInTheDocument();
    // Retired restorably unless they are removed for good.
    expect(screen.getByRole("checkbox", { name: REMOVAL_WORDS.forGood })).not.toBeChecked();
  });

  it("preserves an admin's shared-source credential rotation without offering another person's account", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue(LISTED);
    render(<SourcesList org="acme" namespace="docs" place={place} manageable connectedManageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for design-docs" }));
    const menu = await screen.findByRole("menu", { name: "Actions for design-docs" });
    expect(within(menu).getByRole("menuitem", { name: "Rotate credential" })).toBeInTheDocument();
    expect(within(menu).getByRole("menuitem", { name: "Check" })).toBeInTheDocument();
    expect(within(menu).getByRole("menuitem", { name: "Sync now" })).toBeInTheDocument();
    expect(within(menu).getByRole("menuitem", { name: "Retire" })).toBeInTheDocument();
    expect(within(menu).queryByRole("menuitem", { name: "Manage connection" })).not.toBeInTheDocument();
  });

  it("shows an incomplete pass and pending request as reported, then refreshes the document counts", async () => {
    writer();
    const source = connectedSource("own-folder", "alice");
    sources.listKnowledgeSources
      .mockResolvedValueOnce({
        enabled: true,
        sources: [
          {
            ...source,
            sync: {
              ...source.sync,
              requested_at: "2026-01-01T00:11:00Z",
              documents_seen: 6,
              changed: 3,
              unconverted: 2,
              unconverted_reasons: { too_large: 2 },
              skipped: 1,
              error: "listing: incomplete search",
              cut_reason: "reader_bound",
            },
          },
        ],
      })
      .mockResolvedValueOnce({
        enabled: true,
        sources: [{ ...source, sync: { ...source.sync, documents_seen: 8, changed: 8 } }],
      });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    expect(await screen.findByText("Incomplete")).toBeInTheDocument();
    expect(screen.getByText("6 documents listed · 3 written · 2 not converted · 1 skipped")).toBeInTheDocument();
    expect(screen.getByText(/sync requested/)).toBeInTheDocument();
    expect(screen.queryByText(/^Syncing$/)).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Refresh sources" }));
    expect(await screen.findByText("8 documents listed · 8 written")).toBeInTheDocument();
    expect(screen.queryByText("Incomplete")).not.toBeInTheDocument();
    expect(screen.queryByText(/sync requested/)).not.toBeInTheDocument();
    expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2);
  });

  it("the source row shows how many files a suite holds", async () => {
    const base = LISTED.sources[0]!;
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [
        { ...base, sync: { ...base.sync, checks_held: [], checks_held_total: 3 } },
        // A source that holds none, as a mirrored source and an older server answer it.
        { ...base, name: "handbook" },
      ],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const row = (await screen.findByRole("button", { name: "design-docs" })).closest("li")!;
    expect(within(row).getByText("4 documents listed · 4 written · 3 held by a suite")).toBeInTheDocument();
    const other = screen.getByRole("button", { name: "handbook" }).closest("li")!;
    expect(within(other).getByText("4 documents listed · 4 written")).toBeInTheDocument();
    expect(other).not.toHaveTextContent("held by a suite");
  });

  it.each([
    [0, null],
    [3, "Held (3)"],
    [201, "Held (200+)"],
  ])("shows an admin the held link of a source holding %i values", async (n, text) => {
    const base = LISTED.sources[0]!;
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [{ ...base, sync: { ...base.sync, held_now: n } }],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const row = (await screen.findByRole("button", { name: "design-docs" })).closest("li")!;
    if (text) expect(within(row).getByRole("button", { name: text })).toBeInTheDocument();
    else expect(within(row).queryByRole("button", { name: /^Held/ })).toBeNull();
    // The count comes with the list: no held list is read for the link.
    expect(sources.knowledgeSourceHeld).not.toHaveBeenCalled();
  });

  it("shows a reader no held link, and a mirrored source's admin no link but a menu entry", async () => {
    const base = LISTED.sources[0]!;
    const list = {
      enabled: true,
      sources: [
        { ...base, sync: { ...base.sync, held_now: 3 } },
        { ...base, name: "handbook", access: "mirrored", sync: { ...base.sync, held_now: null } },
      ],
    };
    sources.listKnowledgeSources.mockResolvedValue(list);
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    await screen.findByRole("button", { name: "design-docs" });
    expect(screen.queryByRole("button", { name: "Held (3)" })).toBeNull();
    cleanup();
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.knowledgeSourceHeld.mockResolvedValue({
      items: [],
      next_cursor: "",
      item_id: "",
      state: "",
      rewritten: false,
      revision: 0,
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const row = (await screen.findByRole("button", { name: "handbook" })).closest("li")!;
    expect(within(row).queryByRole("button", { name: /^Held/ })).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Actions for handbook" }));
    const menu = await screen.findByRole("menu", { name: "Actions for handbook" });
    await userEvent.click(within(menu).getByRole("menuitem", { name: "Held values…" }));
    expect(await screen.findByText("No held values.")).toBeInTheDocument();
    expect(sources.knowledgeSourceHeld).toHaveBeenCalledWith(
      { org: "acme", namespace: "docs" },
      "handbook",
      {},
      expect.anything(),
    );
  });

  it("keeps Edit items off after an unconfirmed save whose re-read answers 401", async () => {
    writer();
    const initial = {
      ...connectedSource("own-selection", "alice"),
      items: [
        { type: "file", id: "removed-file" },
        { type: "file", id: "remaining-file" },
      ],
    };
    sources.listKnowledgeSources
      .mockReset()
      .mockResolvedValueOnce({ enabled: true, sources: [initial] })
      .mockRejectedValueOnce(new ApiError({ status: 401, code: "UNAUTHENTICATED", message: "session ended" }))
      .mockResolvedValue({ enabled: true, sources: [initial] });
    // The manual refresh after the failed read is held open.
    let finish!: (value: KnowledgeSourceList) => void;
    sources.listKnowledgeSources.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          finish = resolve;
        }),
    );
    sources.updateKnowledgeSource.mockReset().mockRejectedValueOnce(new TypeError("Failed to fetch"));
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for own-selection" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Edit items" }));
    await userEvent.click(await screen.findByRole("checkbox", { name: "File removed-file" }));
    await userEvent.click(screen.getByRole("button", { name: "Review changes" }));
    await userEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await screen.findByText(/Save could not be confirmed/);
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
    await userEvent.click(await screen.findByRole("button", { name: "Actions for own-selection" }));
    const menu = await screen.findByRole("menu", { name: "Actions for own-selection" });
    expect(within(menu).getByRole("menuitem", { name: "Edit items" })).toHaveAttribute("aria-disabled", "true");
    expect(within(menu).getByText("Refresh sources to load the current items.")).toBeInTheDocument();
    await userEvent.keyboard("{Escape}");
    // While that refresh runs, the item says so; a read that succeeds offers it again.
    await userEvent.click(screen.getByRole("button", { name: "Refresh sources" }));
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(3));
    await userEvent.click(await screen.findByRole("button", { name: "Actions for own-selection" }));
    const reading = await screen.findByRole("menu", { name: "Actions for own-selection" });
    expect(within(reading).getByRole("menuitem", { name: "Edit items" })).toHaveAttribute("aria-disabled", "true");
    expect(within(reading).getByText("Loading the current items.")).toBeInTheDocument();
    await userEvent.keyboard("{Escape}");
    await act(async () => finish({ enabled: true, sources: [initial] }));
    await userEvent.click(await screen.findByRole("button", { name: "Actions for own-selection" }));
    expect(await screen.findByRole("menuitem", { name: "Edit items" })).not.toHaveAttribute("aria-disabled", "true");
  });

  it.each(["settled", "pending"])("reloads current items before reopening an unconfirmed %s edit", async (outcome) => {
    writer();
    const initial = {
      ...connectedSource("own-selection", "alice"),
      items: [
        { type: "file", id: "removed-file" },
        { type: "file", id: "remaining-file" },
      ],
    };
    let finish!: (value: KnowledgeSourceList) => void;
    sources.listKnowledgeSources
      .mockReset()
      .mockResolvedValue({ enabled: true, sources: [{ ...initial, items: [] }] })
      .mockResolvedValueOnce({ enabled: true, sources: [initial] });
    sources.listKnowledgeSources.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          finish = resolve;
        }),
    );
    let failSave!: (error: Error) => void;
    sources.updateKnowledgeSource.mockReset();
    if (outcome === "pending") {
      sources.updateKnowledgeSource.mockImplementationOnce(
        () =>
          new Promise((_, reject) => {
            failSave = reject;
          }),
      );
    } else {
      sources.updateKnowledgeSource.mockRejectedValueOnce(new TypeError("Failed to fetch"));
    }
    sources.updateKnowledgeSource.mockResolvedValueOnce({});
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} connectedManageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for own-selection" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Edit items" }));
    await userEvent.click(await screen.findByRole("checkbox", { name: "File removed-file" }));
    await userEvent.click(screen.getByRole("button", { name: "Review changes" }));
    await userEvent.click(screen.getByRole("button", { name: "Save changes" }));
    if (outcome === "pending") {
      await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
      await userEvent.keyboard("{Escape}");
      expect(screen.getByRole("dialog")).toBeInTheDocument();
      expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(1);
      expect(sources.updateKnowledgeSource).toHaveBeenCalledTimes(1);
      await act(async () => {
        failSave(new TypeError("Failed to fetch"));
      });
    }
    await screen.findByText(/Save could not be confirmed/);
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
    const action = screen.getByRole("button", { name: "Actions for own-selection" });
    await waitFor(() => expect(screen.getByRole("region", { name: "Document sources · acme/docs" })).toHaveFocus());
    await userEvent.click(action);
    const edit = await screen.findByRole("menuitem", { name: "Edit items" });
    expect(edit).toHaveAttribute("aria-disabled", "true");
    expect(screen.getByText("Loading the current items.")).toBeInTheDocument();
    await userEvent.click(edit);
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    expect(sources.updateKnowledgeSource).toHaveBeenCalledTimes(1);
    await userEvent.keyboard("{Escape}");
    await act(async () => {
      finish({
        enabled: true,
        sources: [
          {
            ...initial,
            items: [
              { type: "file", id: "remaining-file" },
              { type: "file", id: "kept-file" },
            ],
          },
        ],
      });
    });
    await userEvent.click(await screen.findByRole("button", { name: "Actions for own-selection" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Edit items" }));
    expect(await screen.findByRole("checkbox", { name: "File remaining-file" })).not.toBeChecked();
    expect(screen.queryByRole("checkbox", { name: "File removed-file" })).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole("checkbox", { name: "File remaining-file" }));
    await userEvent.click(screen.getByRole("button", { name: "Review changes" }));
    await userEvent.click(screen.getByRole("button", { name: "Save changes" }));
    expect(sources.updateKnowledgeSource).toHaveBeenNthCalledWith(
      2,
      { org: "acme", namespace: "docs" },
      "own-selection",
      { remove_items: [{ type: "file", id: "remaining-file" }] },
    );
  });

  it("words a source's details and the add dialog for the place the list belongs to", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    const listed = LISTED.sources[0]!;
    const access_rule = { reader_policy: "collection_wide", stores_copy: true, later_matches: true };
    sources.listKnowledgeSources.mockResolvedValue(LISTED);
    sources.inspectKnowledgeSource.mockResolvedValue({ ...listed, access_rule, documents: [] });
    render(
      <SourcesList org="acme" namespace="col-research" place={{ label: "Research", noun: "collection" }} manageable />,
    );
    // A collection's copy never calls it a namespace or a repository.
    const rule =
      "Everyone who can see this collection can read the copies. The provider's permissions are not checked.";
    await userEvent.click(await screen.findByRole("button", { name: "design-docs" }));
    expect(await screen.findByText(rule)).toBeInTheDocument();
    await userEvent.keyboard("{Escape}");
    await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
    await userEvent.click(screen.getByRole("button", { name: "Add a source" }));
    await userEvent.click(await screen.findByRole("radio", { name: "Shared credential" }));
    expect(screen.getByText(rule)).toBeInTheDocument();
  });

  /** The Library's list of Team library, with Research to pick, for an admin who adds with a
   *  shared credential. `answers`: whether sync is on, who the add says reads the copies, and
   *  the fields an older server stores the source without. */
  function library(
    answers: { enabled: boolean; policy: string; ignored?: string[] } = { enabled: true, policy: "collection_wide" },
  ) {
    // A service account has no connected account of its own: the form opens on a shared credential.
    useStore.setState({
      whoami: { authenticated: true, subject: "sa:loader", org: "acme", roles: ["admin"], is_service_account: true },
    });
    sources.listKnowledgeSources.mockImplementation(async () => ({ enabled: answers.enabled, sources: [] }));
    sources.addKnowledgeSource.mockImplementation(
      async (id: { namespace: string }, _form: unknown, dry_run: boolean) => ({
        name: "design-docs",
        kind: "gdrive",
        namespace: id.namespace,
        config: {},
        probe: { documents: 3, more: false, sample: [] },
        dry_run,
        access_rule: { reader_policy: answers.policy, stores_copy: true, later_matches: true },
        ...(dry_run || !answers.ignored ? {} : { ignored_args: answers.ignored }),
      }),
    );
    grants.listGrants.mockResolvedValue({ rows: [], next_cursor: null });
    const rows = [entry("col-team", { title: "Team library" }), entry("col-research", { title: "Research" })];
    const onOpenPlace = vi.fn();
    const destinations = {
      collections: { kept: { rows, truncated: false }, error: null },
      repeated: new Set<string>(),
      byName: new Map(rows.map((c) => [c.namespace, c])),
      onOpenPlace,
    };
    render(
      <SourcesList
        org="acme"
        namespace="col-team"
        place={{ label: "Team library", noun: "collection" }}
        manageable
        destinations={destinations}
      />,
    );
    /** Adds design-docs to `label`, describing `repo` when given, and waits for the dialog
     *  to close or to say what the source was added without. */
    const addTo = async (label: string, repo?: string) => {
      const item = (text: string) =>
        [...document.querySelectorAll<HTMLElement>("[cui-select-item]")].find((i) => i.textContent === text);
      const pick = async (text: string) => {
        await waitFor(() => expect(item(text)).toBeTruthy());
        await userEvent.click(item(text) as HTMLElement);
      };
      await userEvent.click(await screen.findByRole("button", { name: "Add a source" }));
      await userEvent.click(await screen.findByRole("button", { name: /Destination/ }));
      await pick(label);
      // One input event a field: each typed key would draw the dialog again.
      await userEvent.click(screen.getByLabelText(/^Name/));
      await userEvent.paste("design-docs");
      await userEvent.click(screen.getByLabelText(/^Folders/));
      await userEvent.paste("1AbCdEfGhIjKlMnOp");
      await userEvent.click(screen.getByLabelText(/^Service account key/));
      await userEvent.paste('{"type": "service_account"}');
      if (repo) {
        await userEvent.click(await screen.findByLabelText("Repository its documents describe"));
        await pick(repo);
      }
      await waitFor(() => expect(screen.getByRole("button", { name: "Check" })).toBeEnabled());
      await userEvent.click(screen.getByRole("button", { name: "Check" }));
      await screen.findByText(/lists 3 documents/);
      await userEvent.click(screen.getByRole("button", { name: "Add source" }));
      await waitFor(() =>
        expect(screen.queryByRole("dialog") === null || screen.queryByText(/^Added without/) !== null).toBe(true),
      );
    };
    const listed = (namespace: string) =>
      sources.listKnowledgeSources.mock.calls.filter(([id]) => id.namespace === namespace).length;
    /** The last toast: its message and the one action it carries. */
    const added = () => {
      const [message, , opts] = vi.mocked(toast).mock.calls.at(-1) ?? [];
      return { message, action: opts?.action };
    };
    return { addTo, listed, added, onOpenPlace };
  }

  const ADDED_IN_VIEW = "Added design-docs. The first sync runs at the next scheduled pass.";

  it("names the collection in the toast and offers Open when the source lands elsewhere", async () => {
    const { addTo, listed, added, onOpenPlace } = library();
    await addTo("Research");
    expect(sources.addKnowledgeSource.mock.calls.map(([id, , dry]) => [id.namespace, dry])).toEqual([
      ["col-research", true],
      ["col-research", false],
    ]);
    expect([added().message, added().action?.label]).toEqual(["Added design-docs to Research", "Open"]);
    added().action?.run();
    expect(onOpenPlace).toHaveBeenCalledWith("col-research");
    // The list in view holds nothing new: it was read once, when it opened.
    expect(listed("col-team")).toBe(1);

    // Added to the place in view: the toast names no place, and the list is read again.
    await addTo("Team library");
    expect(added().message).toBe(ADDED_IN_VIEW);
    await waitFor(() => expect(listed("col-team")).toBe(2));
    // Two passes through the add dialog.
  }, 15_000);

  // Fails when the page toasts success beside the dialog's line for a source an older
  // server stored without a field the form sent.
  it("toasts no success for a source added without a field, and keeps Open for one elsewhere", async () => {
    repos.sharedCodeRepos.mockResolvedValue([
      { namespace: "code-api", repo: "acme/api", repo_key: "github.com/acme/api" } as CodeRepoSummary,
    ]);
    const { addTo, listed, added } = library({ enabled: true, policy: "collection_wide", ignored: ["repo"] });
    await addTo("Team library", "acme/api");
    expect(screen.getByRole("status", { name: "" })).toHaveTextContent("Added without the repository.");
    expect(toast).not.toHaveBeenCalled();
    // The list shows the stored source.
    await waitFor(() => expect(listed("col-team")).toBe(2));
    const close = within(screen.getByRole("dialog"))
      .getAllByRole("button", { name: "Close" })
      .find((b) => b.textContent === "Close") as HTMLElement;
    await userEvent.click(close);
    await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());

    // Elsewhere Open still leads to it, in a toast that is no success.
    await addTo("Research", "acme/api");
    expect([added().message, added().action?.label]).toEqual(["Added design-docs to Research", "Open"]);
    expect(vi.mocked(toast).mock.lastCall?.[1]).toBe("info");
    // Two passes through the add dialog.
  }, 15_000);

  it("the Added toast offers Sync now for a shared source in view, and not beside Open or for a connected one", async () => {
    const answers = { enabled: true, policy: "collection_wide" };
    const { addTo, listed, added } = library(answers);
    sources.syncKnowledgeSourceNow.mockResolvedValue({
      name: "design-docs",
      enabled: true,
      starts_after: "2026-01-01T00:02:00+00:00",
    });
    await addTo("Team library");
    expect([added().message, added().action?.label]).toEqual([ADDED_IN_VIEW, "Sync now"]);
    // Pressing it records the request, says when the turn starts as the row's Sync now
    // does, and reads the list again, whose row then shows the request.
    await waitFor(() => expect(listed("col-team")).toBe(2));
    const syncNow = added().action;
    syncNow?.run();
    await waitFor(() => expect(toast).toHaveBeenLastCalledWith("Sync starts within a minute", "ok"));
    expect(sources.syncKnowledgeSourceNow.mock.calls).toEqual([
      [{ org: "acme", namespace: "col-team" }, "design-docs", false],
    ]);
    await waitFor(() => expect(listed("col-team")).toBe(3));
    // A refused request is shown as a failure, with the server's words.
    const refusal = failure();
    sources.syncKnowledgeSourceNow.mockRejectedValueOnce(refusal);
    syncNow?.run();
    await waitFor(() => expect(toastError).toHaveBeenCalledWith("Couldn't request a sync of design-docs", refusal));

    // Elsewhere Open is the toast's one action: Sync now is on the row, in that place.
    await addTo("Research");
    expect(added().action?.label).toBe("Open");

    // Copies the provider's permissions decide, as a connected source's are: a request
    // would wait for the scheduled pass anyway, so the toast offers none.
    answers.policy = "source_permission_checked";
    await addTo("Team library");
    expect(added()).toEqual({ message: ADDED_IN_VIEW, action: undefined });
    // Three passes through the add dialog.
  }, 15_000);

  it("says nothing of a first sync, and offers no Sync now, while sync is off", async () => {
    const { addTo, added } = library({ enabled: false, policy: "collection_wide" });
    await addTo("Team library");
    expect(added()).toEqual({ message: "Added design-docs", action: undefined });
  });

  const ASSIGNED_TOAST = "Assigned notes to sa:fleet:scout. It imports at the worker's next turn.";

  /** In the open add dialog: chooses the worker subject's connection, fills its form,
   *  reviews and saves, and waits for the dialog to close. */
  async function assign() {
    sources.previewAssignment.mockResolvedValue({ ...NOTES_PREVIEW, created: true, item_count: 1 });
    sources.assignSource.mockResolvedValue({
      name: "notes",
      source_id: NOTES_PREVIEW.source_id,
      created: true,
      changed: true,
    });
    await userEvent.click(await screen.findByRole("radio", { name: "A worker subject's connection" }));
    await screen.findByLabelText("Worker subject");
    // One input event a field: each typed key would draw the dialog again.
    const fields: [string | RegExp, string][] = [
      [/^Name/, "notes"],
      ["Worker subject", "sa:fleet:scout"],
      ["Reader", "wiki_pages"],
      ["Connection reference", "conn-7"],
      ["Generation", "3"],
      ["Profile digest", "ab".repeat(32)],
      ["Items", "page-1"],
    ];
    for (const [label, value] of fields) fireEvent.change(screen.getByLabelText(label), { target: { value } });
    await waitFor(() => expect(screen.getByRole("button", { name: "Review" })).toBeEnabled());
    await userEvent.click(screen.getByRole("button", { name: "Review" }));
    await waitFor(() => expect(screen.getByRole("button", { name: "Save" })).toBeEnabled());
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
  }

  // Fails when a saved assignment leaves the list as it was, or leaves the focus on the
  // button that opened the dialog, away from the row that appeared.
  it("an assignment saved here reads the list again and puts the focus on the new row's name", async () => {
    // A service account has no connected account of its own: the form opens on a shared credential.
    useStore.setState({
      whoami: { authenticated: true, subject: "sa:loader", org: "acme", roles: ["admin"], is_service_account: true },
    });
    sources.listKnowledgeSources.mockReset();
    sources.listKnowledgeSources
      .mockResolvedValueOnce({ enabled: true, sources: [] })
      .mockResolvedValue({ enabled: true, sources: [LISTED.sources[0]!, ASSIGNED_NOTES] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Add a source" }));
    await assign();
    expect(sources.assignSource.mock.calls.map(([id]) => id)).toEqual([{ org: "acme", namespace: "docs" }]);
    expect(toast).toHaveBeenCalledWith(ASSIGNED_TOAST, "ok");
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
    await waitFor(() => expect(screen.getByRole("button", { name: "notes" })).toHaveFocus());
  });

  // Fails when a source assigned in another collection makes the list in view read again,
  // or moves the focus to a row that is not the new source's.
  it("an assignment saved to another place leaves this list alone", async () => {
    const { listed } = library();
    await userEvent.click(await screen.findByRole("button", { name: "Add a source" }));
    await userEvent.click(await screen.findByRole("button", { name: /Destination/ }));
    const research = () =>
      [...document.querySelectorAll<HTMLElement>("[cui-select-item]")].find((i) => i.textContent === "Research");
    await waitFor(() => expect(research()).toBeTruthy());
    await userEvent.click(research() as HTMLElement);
    await assign();
    expect(sources.assignSource.mock.calls.map(([id]) => id.namespace)).toEqual(["col-research"]);
    expect(toast).toHaveBeenCalledWith(ASSIGNED_TOAST, "ok");
    await waitFor(() => expect(screen.getByRole("button", { name: "Add a source" })).toHaveFocus());
    expect(listed("col-team")).toBe(1);
  });
});

describe("a source's excluded documents", () => {
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    useStore.setState({ whoami: null, sessionExpired: false });
  });
  const listed = (excluded?: number): KnowledgeSourceList => ({
    ...LISTED,
    sources: [{ ...LISTED.sources[0]!, ...(excluded === undefined ? {} : { excluded }) }],
  });

  // Fails when a source that excludes documents says nothing of them on its row, or one
  // that excludes none, or that a server a release behind lists, prints a count.
  it("a row counts its excluded documents", async () => {
    sources.listKnowledgeSources.mockResolvedValue(listed(3));
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const row = (await screen.findByRole("button", { name: "design-docs" })).closest("li")!;
    expect(within(row).getByText("3 excluded")).toBeInTheDocument();
    for (const count of [0, undefined]) {
      cleanup();
      sources.listKnowledgeSources.mockResolvedValue(listed(count));
      render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
      await screen.findByRole("button", { name: "design-docs" });
      expect(screen.queryByText(/excluded/)).toBeNull();
    }
  });

  // Fails when an exclusion made in a source's details leaves the row's count as it was
  // or the page that lists the documents untold, or when a refused one reads the list
  // again or tells the page.
  it("a change in the details reads the list again and tells the page", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue(listed(0));
    sources.inspectKnowledgeSource.mockResolvedValue({
      ...LISTED.sources[0]!,
      documents: [
        { source_uri: "drive/a.md", title: "Runbook", source_revision: "1", ingested_at: "", document_id: "a" },
        { source_uri: "drive/b.md", title: "Pricing", source_revision: "1", ingested_at: "", document_id: "b" },
      ],
      exclusions: [],
    });
    const onExclusionsChanged = vi.fn();
    render(
      <>
        <SourcesList org="acme" namespace="docs" place={place} manageable onExclusionsChanged={onExclusionsChanged} />
        <ConfirmViewport />
      </>,
    );
    const user = userEvent.setup();
    const exclude = async (title: string) => {
      await user.click(await screen.findByRole("button", { name: `Exclude ${title}` }));
      const confirm = await screen.findByRole("dialog", { name: "Exclude this document from design-docs?" });
      await user.click(within(confirm).getByRole("button", { name: "Exclude" }));
    };
    await user.click(await screen.findByRole("button", { name: "design-docs" }));
    // A refusal changes nothing: the list is not read again and the page is not told.
    sources.excludeFromSource.mockRejectedValueOnce(failure());
    await exclude("Runbook");
    await waitFor(() => expect(sources.excludeFromSource).toHaveBeenCalledTimes(1));
    await waitFor(() =>
      expect(screen.getByRole("button", { name: "Exclude Runbook" })).not.toHaveAttribute("aria-busy"),
    );
    expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(1);
    expect(onExclusionsChanged).not.toHaveBeenCalled();

    sources.excludeFromSource.mockResolvedValueOnce({ name: "design-docs", excluded: 1, retired: ["drive/a.md"] });
    await exclude("Runbook");
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
    expect(sources.excludeFromSource).toHaveBeenLastCalledWith(
      { org: "acme", namespace: "docs" },
      "design-docs",
      { add: ["drive/a.md"] },
      null,
    );
    expect(onExclusionsChanged).toHaveBeenCalledTimes(1);
    // The details stay open on the list they hold.
    expect(screen.getByRole("dialog", { name: "design-docs" })).toBeInTheDocument();
  });
});

describe("a slack source's row", () => {
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    useStore.setState({ whoami: null, sessionExpired: false });
  });

  const channel = (id: string, name: string, status = "ok") => ({ id, name, status, read_from: "" });
  const SLACK: KnowledgeSource = {
    ...LISTED.sources[0]!,
    name: "eng-slack",
    kind: "slack",
    config: {},
    items: [
      { type: "channel", id: "C0123ABCD" },
      { type: "channel", id: "C0456EFGH" },
    ],
    channels: [channel("C0123ABCD", "design"), channel("C0456EFGH", "leadership")],
  };
  const row = async () => {
    const button = await screen.findByRole("button", { name: "eng-slack" });
    return button.closest("li") as HTMLElement;
  };

  it("a healthy source shows its channel count and no channel line", async () => {
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [SLACK] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const li = await row();
    expect(within(li).getByText("2 channels")).toBeInTheDocument();
    expect(li.textContent).not.toMatch(/became private|Slack limited|Behind:/);
  });

  // Fails when channels waiting for their notice go unsaid on the row, or a source with
  // none waiting shows the note.
  it("notes how many followed channels wait for their notice", async () => {
    const following: KnowledgeSource = {
      ...SLACK,
      items: [...(SLACK.items ?? []), { type: "follow", include: ["eng-*"], exclude: [] }],
      follow: {
        include: ["eng-*"],
        exclude: [],
        resolved_at: "2026-12-01T09:00:00+00:00",
        read: "ok",
        pending: 3,
        oldest_pending_since: "2026-12-01T09:00:00+00:00",
        skipped_count: 0,
        skipped: [],
        overlap: [],
      },
    };
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [following] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    expect(within(await row()).getByText("3 waiting")).toBeInTheDocument();
    cleanup();
    sources.listKnowledgeSources.mockResolvedValue({
      enabled: true,
      sources: [{ ...following, follow: { ...following.follow!, pending: 0, oldest_pending_since: "" } }],
    });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    expect(within(await row()).queryByText(/waiting$/)).toBeNull();
  });

  it("names the first stopped channel, and no raw not_in_channel error beside it", async () => {
    const stopped: KnowledgeSource = {
      ...SLACK,
      channels: [
        channel("C0123ABCD", "design", "not_in_channel"),
        channel("C0456EFGH", "leadership", "channel_private"),
      ],
      sync: { ...SLACK.sync, status: "failed", error: "not_in_channel: #design" },
    };
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [stopped] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const li = await row();
    expect(
      within(li).getByText(
        "The app was removed from #design. Nothing was deleted. Invite it back, then read the channel again. +1 more",
      ),
    ).toBeInTheDocument();
    expect(within(li).queryByText("not_in_channel: #design")).toBeNull();
  });

  it("shows when a rate-limited source continues, and a warning past 26 hours behind", async () => {
    const due = new Date(Date.now() + 12 * 60_000).toISOString();
    const behind = new Date(Date.now() - 30 * 3600_000).toISOString();
    const limited: KnowledgeSource = {
      ...SLACK,
      sync: {
        ...SLACK.sync,
        status: "rate_limited",
        error: "rate_limited",
        paused_until: due,
        slack_changes_reflected_at: behind,
        slack_reply_edits_reflected_at: new Date().toISOString(),
      },
    };
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [limited] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const li = await row();
    expect(within(li).getByText(new RegExp(`^Rate limited; continues at ${listTimeTitle(due)}`))).toBeInTheDocument();
    expect(
      within(li).getByText(
        `Behind: messages deleted or edited in Slack since ${listTimeTitle(behind)} may still show in Loom.`,
      ),
    ).toBeInTheDocument();
  });

  it("opens the source's details on its Channels heading from Read a channel again…", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    const stopped: KnowledgeSource = {
      ...SLACK,
      channels: [channel("C0123ABCD", "design"), channel("C0456EFGH", "leadership", "channel_private")],
    };
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [stopped] });
    sources.inspectKnowledgeSource.mockResolvedValue({ ...stopped, documents: [] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for eng-slack" }));
    const menu = await screen.findByRole("menu", { name: "Actions for eng-slack" });
    await userEvent.click(within(menu).getByRole("menuitem", { name: "Read a channel again…" }));
    await screen.findByRole("dialog", { name: "eng-slack" });
    await waitFor(() => expect(document.activeElement).toHaveTextContent(/^Channels/));
    expect(screen.getByRole("button", { name: "Read #leadership again" })).toBeInTheDocument();
  });

  it("offers no Read a channel again… while every channel is readable", async () => {
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
    sources.listKnowledgeSources.mockResolvedValue({ enabled: true, sources: [SLACK] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for eng-slack" }));
    const menu = await screen.findByRole("menu", { name: "Actions for eng-slack" });
    expect(within(menu).queryByRole("menuitem", { name: "Read a channel again…" })).toBeNull();
  });
});

describe("a source's retention", () => {
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    vi.useRealTimers();
    useStore.setState({ whoami: null, sessionExpired: false });
  });
  const admin = () =>
    useStore.setState({ whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["admin"] } });
  const PENDING = {
    id: "pc_31",
    cause: "retention",
    deletes_at: "2026-12-13T14:00:00Z",
    documents: 214,
    by_type: { meeting_transcript: 214 },
    previous: { retention_days: 90, retention_scope: "all" },
    next: { retention_days: 30, retention_scope: "all" },
    confirmed_by: "alice",
  };
  const listed = (extra: Partial<KnowledgeSource>): KnowledgeSourceList => ({
    ...LISTED,
    sources: [{ ...LISTED.sources[0]!, name: "board-calls", kind: "recording", retention_days: 30, ...extra }],
  });
  const row = async () => (await screen.findByRole("button", { name: "board-calls" })).closest("li")!;

  // Fails when the row leaves out the retention, a pending deletion's count and time, or
  // when a viewer is offered the Cancel only an admin may send.
  it("shows the retention and each pending deletion, with Cancel for an admin alone", async () => {
    vi.useFakeTimers({ toFake: ["Date"], now: Date.parse("2026-12-13T13:02:00Z") });
    admin();
    sources.listKnowledgeSources.mockResolvedValue(listed({ pending_changes: [PENDING], retention_unknown_time: 12 }));
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const r = await row();
    expect(r).toHaveTextContent(
      "Retention 30 days · 214 meeting transcripts will be deleted at 14:00 UTC (in 58 min) · Cancel",
    );
    expect(within(r).getByText("12 documents have no date and are kept.")).toBeInTheDocument();
    expect(within(r).getByRole("button", { name: /^Cancel the deletion/ })).toBeInTheDocument();

    cleanup();
    useStore.setState({ whoami: { authenticated: true, subject: "bob", org: "acme", roles: ["viewer"] } });
    const { previous: _p, next: _n, confirmed_by: _c, ...seen } = PENDING;
    sources.listKnowledgeSources.mockResolvedValue(listed({ pending_changes: [seen] }));
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    const viewed = await row();
    expect(viewed).toHaveTextContent("214 meeting transcripts will be deleted at 14:00 UTC (in 58 min)");
    expect(within(viewed).queryByRole("button", { name: /^Cancel/ })).toBeNull();
  });

  // Fails when Keep it sends anything, when Stop the deletion sends more than the change's
  // id, or when the list is not read again with the server's sentence as the toast.
  it("Cancel asks first: Keep it sends nothing and Stop the deletion cancels the change", async () => {
    admin();
    sources.listKnowledgeSources.mockResolvedValue(listed({ pending_changes: [PENDING] }));
    sources.setSourceRetention.mockResolvedValue({ restored: "Retention goes back to 90 days." });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const user = userEvent.setup();
    await user.click(within(await row()).getByRole("button", { name: /^Cancel the deletion/ }));
    let dialog = await screen.findByRole("dialog", { name: "Stop the pending deletion?" });
    expect(dialog).toHaveTextContent("Retention goes back to 90 days, and nothing is deleted.");
    await user.click(within(dialog).getByRole("button", { name: "Keep it" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(sources.setSourceRetention).not.toHaveBeenCalled();

    await user.click(within(await row()).getByRole("button", { name: /^Cancel the deletion/ }));
    dialog = await screen.findByRole("dialog", { name: "Stop the pending deletion?" });
    await user.click(within(dialog).getByRole("button", { name: "Stop the deletion" }));
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
    expect(sources.setSourceRetention).toHaveBeenCalledExactlyOnceWith(
      { org: "acme", namespace: "docs" },
      "board-calls",
      { cancel_pending: "pc_31" },
    );
    expect(toast).toHaveBeenCalledWith("Retention goes back to 90 days.", "ok");
  });

  // Fails when a source whose sync stopped on an unreadable store says nothing of it, or
  // offers a viewer its remedy.
  it("says why the sync stopped, with the remedy for an admin", async () => {
    const blocked = (reason: string) => listed({ sync: { ...LISTED.sources[0]!.sync, status: "blocked", reason } });
    const cases: [string, string, string | null][] = [
      [
        "retention_unreadable",
        "Sync stopped: Loom couldn't read this source's retention settings, so it reads and deletes nothing.",
        "Save the retention settings again",
      ],
      [
        "holds_unreadable",
        "Sync stopped: Loom couldn't read this namespace's legal holds, so it deletes nothing.",
        "Check again",
      ],
      [
        "suppression_unreadable",
        "Sync stopped: Loom couldn't read the words kept out after erasures, so it writes nothing that could bring them back.",
        "Check again",
      ],
      [
        "optout_unreadable",
        "Sync stopped: Loom couldn't read the namespace's attribution opt-out list, so it writes no meeting that could name someone on it.",
        "Check again",
      ],
      [
        "exclusion_rules_unreadable",
        "Sync stopped: Loom couldn't read the exclusion rules, so it reads nothing that a rule might exclude.",
        "Save the exclusion rules again",
      ],
    ];
    for (const [reason, line, action] of cases) {
      admin();
      sources.listKnowledgeSources.mockResolvedValue(blocked(reason));
      render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
      const r = await row();
      expect(within(r).getByText(line, { exact: false })).toBeInTheDocument();
      if (action) expect(within(r).getByRole("button", { name: action })).toBeInTheDocument();
      cleanup();
      useStore.setState({ whoami: { authenticated: true, subject: "bob", org: "acme", roles: ["viewer"] } });
      render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
      const viewed = await row();
      expect(within(viewed).getByText(line, { exact: false })).toBeInTheDocument();
      if (action) expect(within(viewed).queryByRole("button", { name: action })).toBeNull();
      cleanup();
    }
  });

  // Fails when Check again does not ask for a sync, or the list is not read again.
  it("Check again asks for a sync", async () => {
    admin();
    sources.listKnowledgeSources.mockResolvedValue(
      listed({ sync: { ...LISTED.sources[0]!.sync, status: "blocked", reason: "holds_unreadable" } }),
    );
    sources.syncKnowledgeSourceNow.mockResolvedValue({ enabled: true, starts_after: "" });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    await userEvent.click(within(await row()).getByRole("button", { name: "Check again" }));
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
    expect(sources.syncKnowledgeSourceNow).toHaveBeenCalledWith(
      { org: "acme", namespace: "docs" },
      "board-calls",
      false,
    );
  });

  // Fails when a Zoom check an older server did not start toasts that it runs, or says so in
  // words of its own.
  it("says a Zoom check the server did not start was not applied", async () => {
    admin();
    const stopped = {
      state: "failed" as const,
      checked: 0,
      total: 1030,
      missing_at_store: 0,
      started_at: "2026-12-12T10:00:00Z",
      finished_at: null,
      usable_until: null,
      error: "Zoom refused the token.",
    };
    sources.listKnowledgeSources.mockResolvedValue(listed({ store_check: stopped }));
    sources.setSourceRetention.mockResolvedValue({ ignored_args: ["start_store_check"] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    await userEvent.click(within(await row()).getByRole("button", { name: "Check again" }));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        "Not applied by this server: the Zoom check. Try again after the upgrade.",
        "info",
      ),
    );
    expect(toast).not.toHaveBeenCalledWith(expect.stringMatching(/^Loom is checking Zoom/), "ok");
    expect(sources.setSourceRetention).toHaveBeenCalledExactlyOnceWith(
      { org: "acme", namespace: "docs" },
      "board-calls",
      { start_store_check: true },
    );
  });

  // Fails when Save the retention settings again writes anything by itself (no build with
  // the dialog saves defaults the admin did not pick), or opens anything but Privacy and
  // retention… at its unreadable step.
  it("Save the retention settings again opens Privacy and retention… with nothing picked", async () => {
    admin();
    const blocked = listed({
      retention_days: 0,
      retention_unreadable: true,
      sync: { ...LISTED.sources[0]!.sync, status: "blocked", reason: "retention_unreadable" },
    });
    sources.listKnowledgeSources.mockResolvedValue(blocked);
    sources.inspectKnowledgeSource.mockResolvedValue({ ...blocked.sources[0]!, documents: [] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const user = userEvent.setup();
    await user.click(within(await row()).getByRole("button", { name: "Save the retention settings again" }));
    const dialog = await screen.findByRole("dialog", { name: "Privacy and retention" });
    expect(await within(dialog).findByText(/The values below are defaults, not what was saved/)).toBeInTheDocument();
    for (const radio of within(dialog).getAllByRole("radio")) expect(radio).not.toBeChecked();
    expect(within(dialog).getByRole("button", { name: "Save" })).toBeDisabled();
    expect(sources.setSourceRetention).not.toHaveBeenCalled();
  });

  // Fails when Save the exclusion rules again writes anything by itself, or opens anything
  // but Privacy and retention… at its Exclusion rules section with the rules Loom couldn't
  // read and their removal.
  it("Save the exclusion rules again opens Privacy and retention… at the exclusion rules", async () => {
    admin();
    const blocked = listed({
      sync: { ...LISTED.sources[0]!.sync, status: "blocked", reason: "exclusion_rules_unreadable" },
    });
    sources.listKnowledgeSources.mockResolvedValue(blocked);
    const unread = {
      rule_id: "r_9",
      kind: "unreadable",
      value: {},
      note: "",
      created_by: "",
      created_at: null,
      removed: 0,
      excluded: 0,
      unchecked: 0,
      pending_change: "",
    };
    sources.inspectKnowledgeSource.mockResolvedValue({ ...blocked.sources[0]!, documents: [], rules: [unread] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const user = userEvent.setup();
    await user.click(within(await row()).getByRole("button", { name: "Save the exclusion rules again" }));
    const dialog = await screen.findByRole("dialog", { name: "Privacy and retention" });
    const heading = await within(dialog).findByRole("heading", { name: "Exclusion rules" });
    await waitFor(() => expect(heading).toHaveFocus());
    expect(within(dialog).getByRole("button", { name: "Remove the rules Loom couldn't read" })).toBeInTheDocument();
    expect(sources.setSourceRules).not.toHaveBeenCalled();
  });

  // Fails when an exclusion rule's pending change offers no Cancel, is stopped through
  // set_retention (which refuses it), or its dialog says retention goes back.
  it("a rule's pending change is stopped through set_rules", async () => {
    admin();
    const change = { ...PENDING, id: "pc_40", cause: "rule:r_14", previous: null, next: null };
    sources.listKnowledgeSources.mockResolvedValue(listed({ pending_changes: [change] }));
    sources.setSourceRules.mockResolvedValue({ removed: "Removed rule r_14; nothing is deleted." });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const user = userEvent.setup();
    await user.click(within(await row()).getByRole("button", { name: /^Cancel the deletion/ }));
    const dialog = await screen.findByRole("dialog", { name: "Stop the pending deletion?" });
    expect(dialog).toHaveTextContent("The rule is removed, and nothing is deleted.");
    await user.click(within(dialog).getByRole("button", { name: "Stop the deletion" }));
    await waitFor(() => expect(sources.listKnowledgeSources).toHaveBeenCalledTimes(2));
    expect(sources.setSourceRules).toHaveBeenCalledExactlyOnceWith({ org: "acme", namespace: "docs" }, "board-calls", {
      cancel_pending: "pc_40",
    });
    expect(sources.setSourceRetention).not.toHaveBeenCalled();
    expect(toast).toHaveBeenCalledWith("Removed rule r_14; nothing is deleted.", "ok");
  });

  // Fails when a source with no retention says nothing of what keeps its documents, says
  // it in another kind's words, or claims a value Loom could not read.
  it.each([
    ["recording", "No retention: kept until someone deletes them in Loom"],
    ["gdrive", "No retention: kept while Drive has them"],
    ["slack", "No retention: kept while Slack has them"],
    ["notion", "No retention: kept while Notion has them"],
    ["linear", "No retention: kept while Linear has them"],
  ])("labels a %s source with no retention", async (kind, label) => {
    sources.listKnowledgeSources.mockResolvedValue(listed({ kind, retention_days: 0 }));
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    expect(within(await row()).getByText(label)).toBeInTheDocument();
    cleanup();
    sources.listKnowledgeSources.mockResolvedValue(listed({ kind, retention_days: 0, retention_unreadable: true }));
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    expect(within(await row()).queryByText(/No retention/)).toBeNull();
    cleanup();
    sources.listKnowledgeSources.mockResolvedValue(listed({ kind, retention_days: 0, access: "mirrored" }));
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    expect(within(await row()).queryByText(/No retention/)).toBeNull();
  });

  // Fails when an admin's menu leaves out Privacy and retention…, puts it after Retire, or
  // a viewer is offered it.
  it("offers an admin Privacy and retention… before Retire", async () => {
    admin();
    sources.listKnowledgeSources.mockResolvedValue(listed({}));
    sources.inspectKnowledgeSource.mockResolvedValue({ ...listed({}).sources[0]!, documents: [] });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    const user = userEvent.setup();
    await user.click(await screen.findByRole("button", { name: "Actions for board-calls" }));
    const menu = await screen.findByRole("menu", { name: "Actions for board-calls" });
    const labels = within(menu)
      .getAllByRole("menuitem")
      .map((item) => item.textContent);
    expect(labels.slice(-2)).toEqual(["Privacy and retention…", "Retire"]);
    await user.click(within(menu).getByRole("menuitem", { name: "Privacy and retention…" }));
    expect(await screen.findByRole("dialog", { name: "Privacy and retention" })).toBeInTheDocument();
    cleanup();
    useStore.setState({ whoami: { authenticated: true, subject: "bob", org: "acme", roles: ["viewer"] } });
    render(<SourcesList org="acme" namespace="docs" place={place} manageable={false} />);
    await row();
    expect(screen.queryByRole("button", { name: "Actions for board-calls" })).toBeNull();
  });

  // Fails when an admin is not told how many deletions legal holds defer, or a row with
  // none says anything.
  it("counts the deletions legal holds defer", async () => {
    admin();
    sources.listKnowledgeSources.mockResolvedValue(listed({ deferred_deletions: { retention: 2, store_retired: 1 } }));
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    expect(within(await row()).getByText("3 deletions deferred by legal holds")).toBeInTheDocument();
    cleanup();
    sources.listKnowledgeSources.mockResolvedValue(listed({ deferred_deletions: {} }));
    render(<SourcesList org="acme" namespace="docs" place={place} manageable />);
    await row();
    expect(screen.queryByText(/deferred by legal holds/)).toBeNull();
  });
});
