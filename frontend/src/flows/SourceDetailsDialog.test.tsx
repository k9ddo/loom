import { useState } from "react";
import { cleanup, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type {
  AccessRule,
  HeldDocument,
  KnowledgeSourceDetail,
  KnowledgeSourceExclusion,
  RuleOut,
  SourceCaller,
} from "../lib/knowledgeSources";
import { ApiError } from "../lib/errors";
import { useStore } from "../lib/state";
import { axeViolations } from "../test/axe";
import * as api from "../api/knowledgeSources";
import { getSuiteAt, readSuiteResults } from "../api/suiteResults";
import { ConfirmViewport } from "../components/ConfirmDialog";
import { ListTime } from "../components/ui/ListTime";
import { ToastViewport } from "../components/Toast";
import { SourceDetailsDialog } from "./SourceDetailsDialog";

/** A reader of the place: no standing on any source. */
const READER: SourceCaller = { subject: "rae", admin: false, writer: false, platformAdmin: false, closed: false };
/** An administrator of the place: the manager of a source added with a shared credential. */
const ADMIN: SourceCaller = { ...READER, subject: "ada", admin: true, writer: true };

const DETAIL: KnowledgeSourceDetail = {
  name: "design-docs",
  kind: "gdrive",
  credential_mode: "shared",
  access: "namespace",
  config: { folder_ids: ["abc", "def"] },
  created_by: "alice",
  created_at: "",
  sync: {
    requested_at: "",
    last_synced_at: "",
    status: "failed",
    documents_seen: 0,
    changed: 0,
    removed: 0,
    unconverted: 0,
    unconverted_reasons: {},
    skipped: 0,
    error: "http_403",
  },
  documents: [{ source_uri: "a.md", title: "Runbook", source_revision: "1", ingested_at: "2000-01-01 00:00:00" }],
};

vi.mock("../api/knowledgeSources", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/knowledgeSources")>()),
  inspectKnowledgeSource: vi.fn(),
  excludeFromSource: vi.fn(),
  updateKnowledgeSource: vi.fn(),
}));

// The cases of a held file are read only when its administrator opens them.
vi.mock("../api/suiteResults", () => ({ readSuiteResults: vi.fn(), getSuiteAt: vi.fn() }));
// The card's clocks and items (Overview.test.tsx and SourceCardDialog.test.tsx read them).
vi.mock("../api/catalog", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/catalog")>()),
  readCardClocks: vi.fn(async () => null),
  readSourceItems: vi.fn(async () => ({ items: [], cut: false })),
}));

beforeEach(() => vi.mocked(api.inspectKnowledgeSource).mockResolvedValue(DETAIL));
afterEach(() => cleanup());

describe("SourceDetailsDialog", () => {
  it("shows the source's settings, its last sync and the documents it wrote", async () => {
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="design-docs"
        noun="repository"
        caller={READER}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    expect(await screen.findByText("abc, def")).toBeInTheDocument();
    expect(screen.getByText("http_403")).toBeInTheDocument();
    expect(screen.getByText("Runbook")).toBeInTheDocument();
    expect(screen.getByText("Sync failed")).toBeInTheDocument();
  });

  it("shows a Zoom source's recording links and the scope its credential lacks for participants", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      name: "standups",
      kind: "recording",
      config: { provider: "zoom", ids: ["81234567890"] },
      recording_links: false,
      participants: "unavailable",
      missing_scope: "meeting:read:list_past_participants:admin",
    });
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="standups"
        noun="repository"
        caller={READER}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    expect(
      await screen.findByText(
        "Participants: unavailable. Add the scope meeting:read:list_past_participants:admin to the Zoom app and rotate the credential.",
      ),
    ).toBeInTheDocument();
    expect(screen.getByText("Recording links")).toBeInTheDocument();
    expect(screen.getByText("Off")).toBeInTheDocument();
  });

  it("says how many of a source's transcripts place each turn in time, and nothing for none", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      name: "standups",
      kind: "recording",
      config: { provider: "zoom", ids: ["81234567890"] },
      time_precision_counts: { turn: 1012, marker: 0, section: 6, pending: 12 },
    });
    const { unmount } = render(
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="standups"
        noun="repository"
        caller={READER}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    expect(
      await screen.findByText(
        "1,012 of 1,030 transcripts have per-turn times. 12 are being read again; 6 have only their 5-minute section: Zoom no longer has them or they could not be read.",
      ),
    ).toBeInTheDocument();
    expect(screen.getByText("Turn times")).toBeInTheDocument();
    unmount();
    // A source with none, a mirrored source among them, answers {} and shows no row.
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({ ...DETAIL, time_precision_counts: {} });
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="design-docs"
        noun="repository"
        caller={READER}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    expect(await screen.findByText("Runbook")).toBeInTheDocument();
    expect(screen.queryByText("Turn times")).not.toBeInTheDocument();
  });

  // Fails when a reader is not told the archive or is offered Edit card…, or when a save
  // from the admin's Edit card dialog leaves the details showing the archive as it was.
  it("tells every reader the archive and lets an admin change it in the Edit card dialog", async () => {
    const lifecycle = { status: "archived" as const, archived_on: "2026-01-31", preferred: ["code-x/new-docs"] };
    let card: KnowledgeSourceDetail["card"] = { lifecycle };
    vi.mocked(api.inspectKnowledgeSource).mockImplementation(async () => ({ ...DETAIL, card }));
    const { unmount } = render(
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="design-docs"
        noun="repository"
        caller={READER}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    expect(await screen.findByText("2026-01-31. Use code-x/new-docs.")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Edit card…" })).not.toBeInTheDocument();
    unmount();

    const onChanged = vi.fn();
    vi.mocked(api.updateKnowledgeSource).mockImplementation(async () => {
      card = { lifecycle: null };
      return { name: "design-docs", card } as never;
    });
    const user = userEvent.setup();
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="design-docs"
        noun="repository"
        caller={ADMIN}
        siblings={["design-docs", "new-docs"]}
        onChanged={onChanged}
        onClose={() => {}}
      />,
    );
    await user.click(await screen.findByRole("button", { name: "Edit card…" }));
    const dialog = await screen.findByRole("dialog", { name: "Edit card: design-docs" });
    await user.clear(await within(dialog).findByLabelText("Archived on"));
    await user.clear(within(dialog).getByLabelText("Preferred sources"));
    await user.click(within(dialog).getByRole("button", { name: "Save" }));
    await waitFor(() => expect(onChanged).toHaveBeenCalled());
    expect(vi.mocked(api.updateKnowledgeSource).mock.calls.at(-1)?.[2]).toEqual({
      archived_on: "",
      preferred_sources: [],
    });
    await waitFor(() => expect(screen.queryByText("2026-01-31. Use code-x/new-docs.")).not.toBeInTheDocument());
    expect(screen.queryByRole("dialog", { name: "Edit card: design-docs" })).not.toBeInTheDocument();
  });

  it("links an admin to the holds that name the source and counts its preserved documents", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      on_hold: true,
      hold_ids: ["H-7"],
      documents_on_hold: 31,
    });
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="legal"
        name="design-docs"
        noun="namespace"
        caller={ADMIN}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    const link = await screen.findByRole("link", { name: "On legal hold H-7, open the hold" });
    expect(link.getAttribute("href")).toContain("hold_ns=legal");
    expect(link).not.toHaveAttribute("tabindex");
    expect(screen.getByText("31 of its documents are preserved")).toBeInTheDocument();
  });

  it("tells an admin the deletions of the source's documents that wait on holds, by cause", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      kind: "recording",
      deferred_deletions: { retention: 2, store_deleted: 1, rule: 0 },
    });
    const user = userEvent.setup();
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="legal"
        name="design-docs"
        noun="namespace"
        caller={ADMIN}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    expect(
      await screen.findByText(/3 deletions wait on legal holds \(retention passed 2, deleted at Zoom 1\)/),
    ).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Legal holds" }));
    expect(useStore.getState().view).toBe("admin:legal_holds");
  });

  it.each([{}, { deferred_deletions: {} }, { deferred_deletions: null }])(
    "says nothing of waiting deletions when none are answered (%j)",
    async (fields) => {
      vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({ ...DETAIL, ...fields });
      render(
        <SourceDetailsDialog
          org="acme"
          namespace="legal"
          name="design-docs"
          noun="namespace"
          caller={READER}
          onChanged={() => {}}
          onClose={() => {}}
        />,
      );
      expect(await screen.findByText("abc, def")).toBeInTheDocument();
      expect(screen.queryByText(/wait on legal holds/)).toBeNull();
      expect(screen.queryByText("Legal hold")).toBeNull();
    },
  );

  it("shows an admin how the source's documents were retired, digests cut short", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      retirements: {
        days: 30,
        counts: [
          { mechanism: "listing", cause: "store_retired", count: 3, last_at: "2026-12-01T09:30:00+00:00" },
          { mechanism: "", cause: "retention", count: 1, last_at: "2026-12-01T09:30:00+00:00" },
        ],
        last_listing: {
          at: "2026-12-01T09:30:00+00:00",
          pass_id: "p_1",
          listing_count: 40,
          listing_digest: "cd".repeat(32),
          profile_digest: "",
          retired: 3,
        },
      },
    });
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="legal"
        name="design-docs"
        noun="namespace"
        caller={ADMIN}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    const heading = await screen.findByRole("heading", { name: "Retirements" });
    const panel = within(heading.closest("section") as HTMLElement);
    expect(panel.getByText("Last 30 days")).toBeInTheDocument();
    expect(panel.getByText("Absent from a complete listing · gone from Google Drive")).toBeInTheDocument();
    expect(panel.getByText("Not recorded · retention passed")).toBeInTheDocument();
    expect(panel.getByText("cdcdcdcd")).toBeInTheDocument();
    expect(panel.getByText("none")).toBeInTheDocument();
    expect(panel.queryByText("cd".repeat(32))).toBeNull();
  });

  it.each([{}, { retirements: null }])("shows no retirements when none are answered (%j)", async (fields) => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({ ...DETAIL, ...fields });
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="legal"
        name="design-docs"
        noun="namespace"
        caller={ADMIN}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    expect(await screen.findByText("abc, def")).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Retirements" })).toBeNull();
  });

  it("shows another person's connected source's hidden details as not available", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      credential_mode: "connected",
      access: "mirrored",
      owned_by_caller: false,
      created_by: "",
      items: [],
      config: {},
      documents: [],
      sync: { ...DETAIL.sync, status: "", error: "", last_synced_at: "" },
    });
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="design-docs"
        noun="repository"
        caller={READER}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    expect(await screen.findByText("The documents are not available to you.")).toBeInTheDocument();
    expect(screen.getAllByText("Not available to you")).toHaveLength(3);
    expect(screen.queryByText("Never synced")).toBeNull();
    expect(screen.queryByText("No document yet.")).toBeNull();
  });

  it("shows a crawl source's withheld details as not available, not as never synced", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      credential_mode: "crawl",
      access: "mirrored",
      created_by: "",
      items: [],
      config: {},
      documents: [],
      sync: { ...DETAIL.sync, status: "", error: "", last_synced_at: "" },
    });
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="design-docs"
        noun="repository"
        caller={READER}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    expect(await screen.findByText("The documents are not available to you.")).toBeInTheDocument();
    expect(screen.getAllByText("Not available to you")).toHaveLength(3);
    expect(screen.queryByText("Never synced")).toBeNull();
  });

  it.each([
    ["a worker connection", { credential_mode: "worker", kind: "mcp" }],
    ["a shared row carrying the worker kind", { kind: "mcp" }],
  ])("shows %s's details as not shown, not as never synced", async (_name, change) => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      ...change,
      created_by: "",
      items: [],
      config: {},
      documents: [],
      sync: { ...DETAIL.sync, status: "", error: "", last_synced_at: "" },
    });
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="design-docs"
        noun="repository"
        caller={READER}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    expect(await screen.findByText("A worker source's documents are not shown.")).toBeInTheDocument();
    expect(screen.getAllByText("Not shown for worker sources")).toHaveLength(3);
    expect(screen.queryByText("Never synced")).toBeNull();
  });

  it("tells an owner the server could not verify their access", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      credential_mode: "connected",
      access: "mirrored",
      owned_by_caller: true,
      created_by: "",
      items: [],
      config: {},
      documents: [],
      sync: { ...DETAIL.sync, status: "", error: "", last_synced_at: "" },
      access_rule: {
        reader_policy: "source_permission_checked",
        reason: "",
        stores_copy: true,
        later_matches: null,
        limits: [],
      },
    });
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="design-docs"
        noun="repository"
        caller={READER}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    expect(await screen.findByText("Your access to this source could not be verified.")).toBeInTheDocument();
    expect(screen.getAllByText("Your access to this source could not be verified")).toHaveLength(3);
    expect(screen.queryByText("Not available to you")).toBeNull();
    // The provider answers no live search for an owner the server could not verify.
    expect(rowLines("Copies")).toEqual(["Loom keeps a copy of each document."]);
    expect(screen.queryByText(OWNER_LIVE)).toBeNull();
  });

  it("words the last turn as the source row does, and shows an ok turn's note as a note", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      sync: { ...DETAIL.sync, status: "ok", error: "3 files too large" },
    });
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="design-docs"
        noun="repository"
        caller={READER}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    expect(await screen.findByText(/Synced with a note/)).toBeInTheDocument();
    expect(screen.getByText("Note")).toBeInTheDocument();
    expect(screen.getByText("3 files too large")).toBeInTheDocument();
    expect(screen.queryByText("Error")).toBeNull();
  });

  it("shows a synced source's last turn time beside its badge", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      sync: { ...DETAIL.sync, status: "ok", error: "", last_synced_at: "2000-01-01 00:00:00" },
    });
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="design-docs"
        noun="repository"
        caller={READER}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    const lastSync = await screen.findByText(/· Synced/);
    expect(lastSync.textContent).toContain("2000");
  });

  // Fails when the rate reads other words than the Library's Rate column, or shows to a
  // caller the server answers no rate.
  it("shows an admin the source's rate, its declared rate and its rate limits once; no line without a rate", async () => {
    const until = new Date(Date.now() + 20 * 60_000).toISOString();
    const rate = {
      state: "paused",
      declared_rps: 5,
      learned_rps: null,
      rate_rps: null,
      paused_until: until,
      rate_limited_24h: 3,
    };
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({ ...DETAIL, rate });
    const dialog = () => (
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="design-docs"
        noun="repository"
        caller={ADMIN}
        onChanged={() => {}}
        onClose={() => {}}
      />
    );
    const { unmount } = render(dialog());
    const line = (await screen.findByText("Rate")).nextElementSibling;
    const { container } = render(<ListTime time={until} quiet />);
    expect(line?.textContent).toBe(`Paused until ${container.textContent} · declared 5 req/s · 3 rate-limited in 24 h`);
    unmount();
    cleanup();
    // A throttled source's words count its rate limits once.
    const throttled = { ...rate, state: "throttled", paused_until: "", rate_limited_24h: 7 };
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({ ...DETAIL, rate: throttled });
    const again = render(dialog());
    const counted = (await screen.findByText("Rate")).nextElementSibling;
    expect(counted?.textContent).toBe("Throttled · 7 in 24 h · declared 5 req/s");
    again.unmount();
    cleanup();
    // The declared rate is named once: as the value, until a learned rate replaces it.
    const ok = { ...rate, state: "ok", paused_until: "", rate_limited_24h: 0 };
    for (const [learned_rps, words] of [
      [null, "5 req/s"],
      [3, "3 req/s · declared 5 req/s"],
    ] as const) {
      vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({ ...DETAIL, rate: { ...ok, learned_rps } });
      const shown = render(dialog());
      expect((await screen.findByText("Rate")).nextElementSibling?.textContent).toBe(words);
      shown.unmount();
      cleanup();
    }
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({ ...DETAIL, rate: null });
    render(dialog());
    await screen.findByText("Runbook");
    expect(screen.queryByText("Rate")).toBeNull();
  });

  it("shows what a source of items reads, which its config form cannot hold", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      config: {},
      items: [
        { type: "folder", id: "abc", recursive: true },
        { type: "filter", name_contains: "Roadmap" },
        { type: "shared_drive", id: "0AbC" },
      ],
      include: ["docs", "pdf"],
    });
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="design-docs"
        noun="repository"
        caller={READER}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    expect(await screen.findByText("Folder abc (with subfolders)")).toBeInTheDocument();
    expect(screen.getByText("Files matching name contains: Roadmap")).toBeInTheDocument();
    expect(screen.getByText("Shared drive 0AbC")).toBeInTheDocument();
    expect(screen.getByText("docs, pdf")).toBeInTheDocument();
  });

  it("shows a recording source's config, which answers no items", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      kind: "recording",
      config: { provider: "zoom", ids: ["123456789"] },
      items: [],
      include: [],
    });
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="design-docs"
        noun="repository"
        caller={READER}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    expect(await screen.findByText("123456789")).toBeInTheDocument();
    expect(screen.getByText("zoom")).toBeInTheDocument();
  });

  const TOKEN =
    "An agent's or a service account's token reads as no person: it gets only what the provider shares with anyone.";
  const OWNER_LIVE = "As its owner you also get live results from the provider in your own searches.";
  /** The texts of the row under `label`, one per line it shows. */
  function rowLines(label: string): string[] {
    const value = screen.getByText(label, { selector: "dt" }).nextElementSibling;
    return [...(value?.children ?? [])].map((line) => line.textContent ?? "");
  }
  // The rule's lines are in Access, which the place's administrator sees.
  const collection = () =>
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="col-team"
        name="design-docs"
        noun="collection"
        caller={ADMIN}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );

  it("words the Who reads row from the server's rule", async () => {
    // The stored `access` disagrees with the rule: the row follows the rule.
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      access: "namespace",
      credential_mode: "connected",
      owned_by_caller: true,
      items: [{ type: "folder", id: "abc" }],
      access_rule: {
        reader_policy: "source_permission_checked",
        reason: "",
        stores_copy: true,
        later_matches: true,
        limits: ["groups_not_expanded", "link_shares_not_read"],
      },
    });
    collection();
    await screen.findByText("Runbook");
    expect(rowLines("Who reads")).toEqual([
      "Someone reads a copy only if they can see this collection and the provider's permissions, as Loom last listed them, also admit them.",
      "A file shared only with a group is shown to no one through that group.",
      "A file shared only by link is shown to no one through the link.",
      TOKEN,
    ]);
    expect(rowLines("Copies")).toEqual([
      "Loom keeps a copy of each document.",
      "Documents that match later are imported too.",
      OWNER_LIVE,
    ]);
    expect(screen.queryByText(/read this destination/)).toBeNull();
  });

  it("names the bound each copy's list is trusted for, and the cap that cuts a longer one", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      access: "mirrored",
      access_rule: {
        reader_policy: "source_permission_checked",
        reason: "",
        stores_copy: true,
        later_matches: false,
        limits: [],
        permission_lag_bound_s: 21_600,
        capped: true,
      },
    });
    collection();
    await screen.findByText("Runbook");
    expect(rowLines("Who reads")).toEqual([
      "Someone reads a copy only if they can see this collection and the provider's permissions, as Loom last listed them, also admit them.",
      "Each copy's access list is trusted for 6 hours after the worker read it: this deployment's cap. The source's own bound is longer and applies again once a platform admin raises the cap.",
      TOKEN,
    ]);
  });

  it("words a shared source's rule without the token line or the owner's live results", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      access: "mirrored",
      access_rule: {
        reader_policy: "collection_wide",
        reason: "",
        stores_copy: true,
        later_matches: false,
        limits: [],
      },
    });
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="code-x"
        name="design-docs"
        noun="repository"
        caller={ADMIN}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    await screen.findByText("Runbook");
    expect(rowLines("Who reads")).toEqual([
      "Everyone who can see this repository can read the copies. The provider's permissions are not checked.",
    ]);
    expect(rowLines("Copies")).toEqual([
      "Loom keeps a copy of each document.",
      "Only the files selected are imported.",
    ]);
    expect(screen.queryByText(/Provider access must be verified/)).toBeNull();
  });

  it("a connected page-store source reads as its owner's alone", async () => {
    // Another reader's view: the server withholds the items, so it answers no later matches.
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      kind: "notion",
      credential_mode: "connected",
      access: "mirrored",
      owned_by_caller: false,
      created_by: "",
      items: [],
      config: {},
      documents: [],
      access_rule: { reader_policy: "owner_only", reason: "", stores_copy: true, later_matches: null, limits: [] },
    });
    collection();
    await screen.findByText("The documents are not available to you.");
    expect(rowLines("Who reads")).toEqual([
      "Only the source's owner reads the copies, whoever can see this collection.",
      TOKEN,
    ]);
    expect(rowLines("Copies")).toEqual(["Loom keeps a copy of each document."]);
    expect(screen.queryByText(/readers whose access Loom can verify/)).toBeNull();
    expect(screen.queryByText(/Provider access must be verified/)).toBeNull();
    expect(screen.queryByText(OWNER_LIVE)).toBeNull();
  });

  it("tells nobody of live results while the server says nobody reads the copies", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      credential_mode: "connected",
      access: "mirrored",
      owned_by_caller: true,
      items: [{ type: "folder", id: "abc" }],
      access_rule: {
        reader_policy: "unavailable",
        reason: "mirrored_sources_off",
        stores_copy: true,
        later_matches: true,
        limits: [],
      },
    });
    collection();
    await screen.findByText("Runbook");
    expect(rowLines("Who reads")).toEqual([
      "Nobody can read the copies: an operator of this deployment has permission-checked sources turned off.",
    ]);
    expect(rowLines("Copies")).toEqual([
      "Loom keeps a copy of each document.",
      "Documents that match later are imported too.",
    ]);
  });

  it.each([
    ["no rule", undefined],
    ["a rule it does not state", { reader_policy: "not_stated", reason: "", stores_copy: null, later_matches: null }],
  ] as const)("says the server does not say when %s is answered", async (_name, access_rule) => {
    for (const access of ["namespace", "mirrored"]) {
      vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
        ...DETAIL,
        access,
        credential_mode: "connected",
        owned_by_caller: true,
        items: [{ type: "folder", id: "abc" }],
        access_rule,
      });
      collection();
      await screen.findByText("Runbook");
      expect(rowLines("Who reads")).toEqual(["This server does not say who can read the copies."]);
      // No fact about the copies was answered, so the row is left out.
      expect(screen.queryByText("Copies")).toBeNull();
      expect(screen.queryByText(OWNER_LIVE)).toBeNull();
      cleanup();
    }
  });

  it("says a policy it does not know is one it does not know", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      access_rule: { reader_policy: "a_later_policy", reason: "", stores_copy: true, later_matches: null, limits: [] },
    });
    collection();
    await screen.findByText("Runbook");
    expect(rowLines("Who reads")).toEqual(["This server states a rule this dashboard does not know."]);
    expect(rowLines("Copies")).toEqual(["Loom keeps a copy of each document."]);
  });

  /** A source worker's registration as any reader of the collection is answered it. */
  const WORKER: KnowledgeSourceDetail = {
    ...DETAIL,
    kind: "mcp",
    credential_mode: "worker",
    access: "mirrored",
    created_by: "",
    items: [],
    config: {},
    documents: [],
    sync: { ...DETAIL.sync, status: "", error: "", last_synced_at: "" },
    worker: { mode: "live", interval_seconds: null, resource_count: 2 },
  };
  const SELECTED = "Only the selected resources; nothing is added later.";
  async function workerRule(access_rule: AccessRule, worker = WORKER.worker) {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({ ...WORKER, worker, access_rule });
    collection();
    await screen.findByText("A worker source's documents are not shown.");
  }

  it("words current team access", async () => {
    await workerRule({
      reader_policy: "current_team_access",
      reason: "",
      stores_copy: false,
      later_matches: false,
      limits: [],
    });
    expect(rowLines("Who reads")).toEqual([
      "The source's owner reads it, and each member of this collection who links their own account reads it through that account.",
    ]);
    expect(rowLines("Copies")).toEqual(["Read from the provider when asked; no copy is kept.", SELECTED]);
  });

  it("says read live, no copy stored", async () => {
    await workerRule({ reader_policy: "owner_only", reason: "", stores_copy: false, later_matches: false, limits: [] });
    // No copy exists, so the sentence names none, and no token line: a worker source
    // has no permission listing.
    expect(rowLines("Who reads")).toEqual(["Only the source's owner reads it, whoever can see this collection."]);
    expect(rowLines("Copies")).toEqual(["Read from the provider when asked; no copy is kept.", SELECTED]);
    expect(screen.queryByText(TOKEN)).toBeNull();
    expect(screen.queryByText(OWNER_LIVE)).toBeNull();
    cleanup();
    // A snapshot keeps one.
    await workerRule(
      { reader_policy: "owner_only", reason: "", stores_copy: true, later_matches: false, limits: [] },
      { mode: "snapshot", interval_seconds: null, resource_count: 2 },
    );
    expect(rowLines("Who reads")).toEqual([
      "Only the source's owner reads the copies, whoever can see this collection.",
    ]);
    expect(rowLines("Copies")).toEqual(["Loom keeps a copy of each document.", SELECTED]);
  });

  it("words copies turned off", async () => {
    await workerRule(
      {
        reader_policy: "unavailable",
        reason: "worker_copies_off",
        stores_copy: null,
        later_matches: false,
        limits: [],
      },
      { mode: "snapshot", interval_seconds: null, resource_count: 2 },
    );
    expect(rowLines("Who reads")).toEqual([
      "Nobody can read this source: an operator of this deployment has stored copies of worker sources turned off.",
    ]);
    // A copy written earlier may still be stored, so the row claims neither state.
    expect(rowLines("Copies")).toEqual([SELECTED]);
  });

  it("words a paused source", async () => {
    await workerRule({
      reader_policy: "unavailable",
      reason: "worker_paused",
      stores_copy: false,
      later_matches: false,
      limits: [],
    });
    expect(rowLines("Who reads")).toEqual(["Nobody can read this source while it is paused."]);
    cleanup();
    // A registration the server cannot read states no rule, and no fact about a copy.
    await workerRule({ reader_policy: "not_stated", reason: "", stores_copy: null, later_matches: null, limits: [] });
    expect(rowLines("Who reads")).toEqual(["This server does not say who can read the copies."]);
    expect(screen.queryByText("Copies")).toBeNull();
  });

  const CHECKED: AccessRule = {
    reader_policy: "source_permission_checked",
    reason: "",
    stores_copy: true,
    later_matches: true,
    limits: [],
  };
  /** A connected folder-store source as its verified owner reads it, synced once. */
  const OWNED: KnowledgeSourceDetail = {
    ...DETAIL,
    credential_mode: "connected",
    access: "mirrored",
    owned_by_caller: true,
    items: [{ type: "folder", id: "abc" }],
    sync: { ...DETAIL.sync, status: "ok", error: "", last_synced_at: "2000-01-01 00:00:00" },
    access_rule: CHECKED,
  };
  const NOT_CURRENT =
    "Nobody can read these copies now: no current listing of the provider's permissions vouches for them. Sync now, on the source's row, starts one.";
  const UNREAD = "Could not be read. Open the source again in a moment.";

  it("words the Permissions row for each state", async () => {
    for (const [change, lines] of [
      [{ permission_evidence: "fresh" }, ["Current."]],
      [{ permission_evidence: "stale" }, ["Not current", NOT_CURRENT]],
      [{ permission_evidence: "unknown" }, [UNREAD]],
      // An owner the server answers no state to, and a server that has no such field.
      [{ permission_evidence: "" }, ["Not stated for now."]],
      [{}, ["Not stated for now."]],
      // A page store's connected source is its owner's alone, and has the state too.
      [{ permission_evidence: "fresh", access_rule: { ...CHECKED, reader_policy: "owner_only" } }, ["Current."]],
    ] as const) {
      vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({ ...OWNED, ...change });
      collection();
      await screen.findByText("Runbook");
      expect(rowLines("Permissions")).toEqual(lines);
      // The row sits in Overview, and the field's wire name is never printed.
      expect(within(screen.getByRole("region", { name: "Overview" })).getByText("Permissions")).toBeInTheDocument();
      expect(document.body.textContent).not.toContain("permission_evidence");
      cleanup();
    }
  });

  it("a source never synced reads as not listed yet", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...OWNED,
      permission_evidence: "stale",
      documents: [],
      sync: { ...OWNED.sync, status: "", last_synced_at: "" },
    });
    collection();
    await screen.findByText("No document yet.");
    expect(rowLines("Permissions")).toEqual([
      "Not listed yet. Nobody can read the copies until the first sync completes.",
    ]);
    expect(screen.queryByText("Not current")).toBeNull();
  });

  it("a reader who is not the owner is told the owner sees it", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...OWNED,
      owned_by_caller: false,
      created_by: "",
      items: [],
      config: {},
      documents: [],
      sync: { ...OWNED.sync, status: "", last_synced_at: "" },
      access_rule: { ...CHECKED, later_matches: null },
      permission_evidence: "",
    });
    collection();
    await screen.findByText("The documents are not available to you.");
    expect(rowLines("Permissions")).toEqual(["Shown to the source's owner."]);
  });

  it("an unknown code never reads as current", async () => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({ ...OWNED, permission_evidence: "a_later_code" });
    collection();
    await screen.findByText("Runbook");
    expect(rowLines("Permissions")).toEqual([UNREAD]);
    expect(screen.queryByText("Current.")).toBeNull();
    expect(document.body.textContent).not.toContain("a_later_code");
  });

  it("shows no Permissions row for a source with no state, or one the server answers no state of", async () => {
    for (const change of [
      // Every reader of the place reads a shared source's copies: no listing decides anything.
      { permission_evidence: "fresh" },
      { access_rule: { ...CHECKED, reader_policy: "collection_wide" }, permission_evidence: "fresh" },
      // A source no person owns, as a reader who is no administrator and an older server
      // answer it: no state, so no row.
      { access: "mirrored", access_rule: CHECKED, permission_evidence: "" },
      { access: "mirrored", access_rule: CHECKED },
      { access: "mirrored", access_rule: CHECKED, credential_mode: "crawl", items: OWNED.items },
      // Nobody reads the copies here, so no listing vouches for anything.
      {
        access: "mirrored",
        access_rule: { ...CHECKED, reader_policy: "unavailable", reason: "auth_off" },
        permission_evidence: "fresh",
      },
      {
        ...OWNED,
        access_rule: { ...CHECKED, reader_policy: "unavailable", reason: "auth_off" },
        permission_evidence: "fresh",
      },
      { ...OWNED, access_rule: undefined, permission_evidence: "fresh" },
    ]) {
      vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({ ...DETAIL, ...change });
      collection();
      await screen.findByText("Runbook");
      expect(screen.queryByText("Permissions")).toBeNull();
      expect(screen.queryByText("Current.")).toBeNull();
      cleanup();
    }
  });

  const UNOWNED_NOT_CURRENT =
    "Nobody can read these copies now: no current listing of the provider's permissions vouches for them. A sync that completes its listing makes them current.";

  it("an administrator reads Not current on a crawl source", async () => {
    // A crawl source as an administrator who is no operator reads it: its details are
    // withheld, sync times included, and its state is answered.
    const crawl = {
      ...DETAIL,
      credential_mode: "crawl",
      access: "mirrored",
      created_by: "",
      items: [],
      config: {},
      documents: [],
      sync: { ...DETAIL.sync, status: "", error: "", last_synced_at: "" },
      access_rule: { ...CHECKED, later_matches: null },
    };
    for (const [code, lines] of [
      ["stale", ["Not current", UNOWNED_NOT_CURRENT]],
      ["fresh", ["Current."]],
      ["unknown", ["Not known. Open the source again in a moment."]],
      // A code this dashboard does not know never reads as current.
      ["a_later_code", ["Not known. Open the source again in a moment."]],
    ] as const) {
      vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({ ...crawl, permission_evidence: code });
      collection();
      await screen.findByText("The documents are not available to you.");
      expect(rowLines("Permissions")).toEqual(lines);
      expect(document.body.textContent).not.toContain("a_later_code");
      // No person connected it.
      expect(screen.queryByText("Connected by")).toBeNull();
      cleanup();
    }
    // The same row for a source read with a shared credential.
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      access: "mirrored",
      access_rule: CHECKED,
      permission_evidence: "stale",
    });
    collection();
    await screen.findByText("Runbook");
    expect(rowLines("Permissions")).toEqual(["Not current", UNOWNED_NOT_CURRENT]);
  });

  it("an administrator reads who connected a source", async () => {
    const hidden = {
      ...OWNED,
      owned_by_caller: false,
      created_by: "",
      items: [],
      config: {},
      documents: [],
      sync: { ...OWNED.sync, status: "", last_synced_at: "" },
      access_rule: { ...CHECKED, later_matches: null },
      permission_evidence: "",
    };
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({ ...hidden, owner_subject: "bob" });
    collection();
    await screen.findByText("The documents are not available to you.");
    expect(screen.getByText("Connected by").nextElementSibling).toHaveTextContent("bob");
    // The owner's state and details stay the owner's.
    expect(rowLines("Permissions")).toEqual(["Shown to the source's owner."]);
    expect(screen.getAllByText("Not available to you")).toHaveLength(3);
    cleanup();
    // A reader who is no administrator is answered no owner, and reads no such row.
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({ ...hidden, owner_subject: "" });
    collection();
    await screen.findByText("The documents are not available to you.");
    expect(screen.queryByText("Connected by")).toBeNull();
    cleanup();
    // The owner reads the row too, wherever the answer carries the field.
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({ ...OWNED, owner_subject: "alice" });
    collection();
    await screen.findByText("Runbook");
    expect(screen.getByText("Connected by").nextElementSibling).toHaveTextContent("alice");
  });
});

describe("the files a required suite holds", () => {
  const SHA_A = "51".repeat(32);
  const SHA_B = "a7".repeat(32);
  const file = (source_uri: string, content_sha256: string, state = "failed"): HeldDocument => ({
    source_uri,
    suite: "finance",
    revision: 3,
    state,
    passed: 4,
    failed: state === "failed" ? 2 : 0,
    unavailable: 0,
    content_sha256,
  });
  const HEADING = "Held by a required regression suite";
  // The held files are in Content, which the place's administrator sees.
  const open = (caller: SourceCaller = ADMIN) =>
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="docs"
        name="design-docs"
        noun="namespace"
        caller={caller}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
  const answer = (sync: Partial<KnowledgeSourceDetail["sync"]>) =>
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      sync: { ...DETAIL.sync, status: "ok", error: "", ...sync },
    });
  afterEach(() => {
    vi.unstubAllGlobals();
    // A case that fails halfway leaves no answer and no call for the next one.
    vi.mocked(readSuiteResults).mockReset();
    vi.mocked(getSuiteAt).mockReset();
  });

  it("the details list each held file and copy its hash", async () => {
    const copied = vi.fn(async (_text: string) => {});
    vi.stubGlobal("navigator", { ...navigator, clipboard: { writeText: copied } });
    // A token narrowed below the namespace is served the second file with no state.
    const narrowed = { ...file("drive/tax.md", SHA_B, ""), passed: null, failed: null, unavailable: null };
    answer({ checks_held: [file("drive/refunds.md", SHA_A), narrowed], checks_held_total: 2 });
    const { baseElement } = open();
    const section = (await screen.findByRole("heading", { name: new RegExp(HEADING) })).closest("section")!;
    expect(section).toHaveTextContent(
      "These files changed at the source and wait for passing results. The stored revision of each stays served.",
    );
    const [first, second] = within(section).getAllByRole("listitem");
    expect(first).toHaveTextContent("drive/refunds.md");
    expect(first).toHaveTextContent("Suite finance, revision 3");
    // The state reads as the Proposals list words it.
    expect(first).toHaveTextContent("2 failed");
    expect(first).toHaveTextContent(SHA_A);
    expect(second).toHaveTextContent("drive/tax.md");
    expect(second).toHaveTextContent(`Suite finance, revision 3${SHA_B}`);
    await userEvent.click(within(second).getByRole("button", { name: "Copy hash of drive/tax.md" }));
    expect(copied).toHaveBeenCalledWith(SHA_B);
    await userEvent.click(within(first).getByRole("button", { name: "Copy hash of drive/refunds.md" }));
    expect(copied).toHaveBeenLastCalledWith(SHA_A);
    expect(section).not.toHaveTextContent("more");
    expect(section).toHaveTextContent(
      "An administrator of the namespace records passing results for a hash from a runner, under the document's address; the next sync writes the file.",
    );
    expect(await axeViolations(baseElement)).toEqual([]);
  });

  it("more held files than listed are counted", async () => {
    answer({ checks_held: [file("drive/refunds.md", SHA_A)], checks_held_total: 23 });
    open();
    const section = (await screen.findByRole("heading", { name: new RegExp(HEADING) })).closest("section")!;
    expect(within(section).getAllByRole("listitem")).toHaveLength(1);
    expect(section).toHaveTextContent("and 22 more");
  });

  it("an assigned source's details list its held documents", async () => {
    // An assigned source's details list no document, and a place with no list of them
    // says so; the held list is drawn from the count the server sent, for a source
    // assigned to a worker subject too.
    const uri = `source-doc:11111111-2222-4333-8444-000000000005:${"c4".repeat(32)}`;
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      kind: "mcp",
      credential_mode: "worker",
      worker_subject: "sa:docs-sync",
      managed_by: "sa:host-control",
      created_by: "",
      config: {},
      documents: [],
      sync: { ...DETAIL.sync, status: "ok", error: "", checks_held: [file(uri, SHA_A)], checks_held_total: 3 },
    });
    open();
    const section = (await screen.findByRole("heading", { name: new RegExp(HEADING) })).closest("section")!;
    expect(screen.getByText("A worker source's documents are not shown.")).toBeInTheDocument();
    const [held] = within(section).getAllByRole("listitem");
    expect(held).toHaveTextContent(uri);
    expect(held).toHaveTextContent("Suite finance, revision 3");
    expect(held).toHaveTextContent("2 failed");
    expect(held).toHaveTextContent(SHA_A);
    expect(within(held).getByRole("button", { name: `Copy hash of ${uri}` })).toBeInTheDocument();
    expect(section).toHaveTextContent("and 2 more");
  });

  // Fails if the cases of a held file are read for another address or hash than the file's,
  // are read before they are asked for, or open inside the list's own scroll box.
  it("an administrator opens a held file's cases", async () => {
    vi.mocked(readSuiteResults).mockResolvedValue({
      covered: true,
      suite: "finance",
      revision: 3,
      required: true,
      state: "failed",
      passed: 1,
      failed: 1,
      unavailable: 0,
      runner: "process:sa:eval-job",
      config: { model: "model-a" },
      recorded_at: "2026-03-04T10:00:00.000Z",
      earlier: 0,
      earlier_failed: 0,
      cases: [
        { case_id: "refund-window", kind: "expect", baseline: "pass", candidate: "fail", change: "regressed" },
        { case_id: "refund-fee", kind: "expect", baseline: "pass", candidate: "pass", change: "same" },
      ],
      kinds: { expect: 2, decline: 0, must_not_state: 0 },
    });
    vi.mocked(getSuiteAt).mockResolvedValue({
      found: true,
      revision: 3,
      memory_keys: [],
      memory_key_prefixes: [],
      cases: [],
      written_by: "human:olga",
      written_at: "2026-03-04T10:00:00.000Z",
    });
    answer({ checks_held: [file("drive/refunds.md", SHA_A), file("drive/tax.md", SHA_B)], checks_held_total: 2 });
    const { baseElement } = open({ ...READER, admin: true });
    const section = (await screen.findByRole("heading", { name: new RegExp(HEADING) })).closest("section")!;
    const list = within(section).getAllByRole("list")[0];
    expect(list.className).toContain("max-h-64");
    expect(list.className).toContain("overflow-y-auto");
    // Two files of one suite: each button names its file.
    expect(within(section).getByRole("button", { name: "Show the cases of drive/tax.md" })).toBeInTheDocument();
    const button = within(section).getByRole("button", { name: "Show the cases of drive/refunds.md" });
    expect(button).toHaveAttribute("aria-expanded", "false");
    expect(readSuiteResults).not.toHaveBeenCalled();
    await userEvent.click(button);
    const table = await within(section).findByRole("table", { name: "Case results" });
    expect(vi.mocked(readSuiteResults).mock.calls.map((call) => call.slice(0, 3))).toEqual([
      [{ org: "acme", namespace: "docs" }, { sourceUri: "drive/refunds.md" }, SHA_A],
    ]);
    expect(button.closest("li")).toContainElement(table);
    expect(list.className).not.toContain("max-h-64");
    expect(list.className).not.toContain("overflow-y-auto");
    expect(await axeViolations(baseElement)).toEqual([]);
    // Closed again, the list is a scroll box again.
    await userEvent.click(button);
    expect(within(section).queryByRole("table")).toBeNull();
    expect(list.className).toContain("max-h-64");
  });

  // Fails if the cases are offered to a role the server refuses the read.
  it("a reader who does not administer the place sees no Content section", async () => {
    answer({ checks_held: [file("drive/refunds.md", SHA_A)], checks_held_total: 1 });
    open({ ...READER, writer: true });
    await screen.findByText("Runbook");
    expect(screen.queryByRole("heading", { name: "Content" })).toBeNull();
    expect(screen.queryByText(HEADING)).toBeNull();
    expect(screen.queryByRole("button", { name: /Copy hash|^Show the cases/ })).toBeNull();
    expect(readSuiteResults).not.toHaveBeenCalled();
  });

  it("a mirrored source shows no held list", async () => {
    // The server answers a source whose copies are in a mirror no held file.
    answer({ checks_held: [], checks_held_total: 0 });
    open();
    await screen.findByText("Runbook");
    expect(screen.queryByText(HEADING)).toBeNull();
    cleanup();
    // A server a release behind sends neither field.
    answer({});
    open();
    await screen.findByText("Runbook");
    expect(screen.queryByText(HEADING)).toBeNull();
    expect(screen.queryByRole("button", { name: /Copy hash/ })).toBeNull();
  });
});

describe("a held retirement", () => {
  const LINE =
    "12 of 40 documents are no longer listed at the source. Loom kept them, because a listing that drops this many at once is not trusted. They stay searchable until a full sync lists them again or someone accepts the loss.";
  // An assigned source, whose sync block the server answers to every reader of the namespace.
  const answer = (sync: Partial<KnowledgeSourceDetail["sync"]>) =>
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce({
      ...DETAIL,
      name: "notes",
      kind: "mcp",
      credential_mode: "worker",
      worker_subject: "sa:fleet:scout",
      managed_by: "sa:host-control",
      created_by: "",
      config: {},
      documents: [],
      sync: { ...DETAIL.sync, status: "ok", error: "", ...sync },
    });
  const open = () =>
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="docs"
        name="notes"
        noun="namespace"
        caller={READER}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );

  // Fails when the details of a source that holds a retirement say nothing of it, leave
  // out when its last full listing completed, or put the row before the last sync.
  it("an assigned source's details say a retirement is held and when its last full listing completed", async () => {
    answer({ absent_held: 12, copies: 40, last_full_at: "2026-03-01T12:30:00+00:00" });
    const { baseElement } = open();
    // The row's label: the last sync prints the same words as its badge, as the list row does.
    const label = await screen.findByText("Retirement held", { selector: "dt" });
    const row = label.nextElementSibling!;
    expect(row).toHaveTextContent(LINE);
    expect(row).toHaveTextContent("Last full listing");
    expect(row.querySelector("time")).toHaveAttribute("datetime", "2026-03-01T12:30:00.000Z");
    const lastSync = screen.getByText("Last sync");
    expect(lastSync.nextElementSibling).toHaveTextContent("Retirement held");
    expect(lastSync.compareDocumentPosition(label) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(await axeViolations(baseElement)).toEqual([]);
  });

  // Fails when a source that holds nothing, or one a server a release behind answers,
  // shows the row.
  it("a source that holds none shows no row", async () => {
    answer({ absent_held: 0, copies: 0, last_full_at: "2026-03-01T12:30:00+00:00" });
    open();
    await screen.findByText("Last sync");
    expect(screen.queryByText("Retirement held")).toBeNull();
    expect(screen.queryByText(/Last full listing/)).toBeNull();
    cleanup();
    answer({});
    open();
    await screen.findByText("Last sync");
    expect(screen.queryByText("Retirement held")).toBeNull();
  });

  // Fails when the row prints a time, or an empty one, while a full listing has started
  // and not completed.
  it("the row has no time while a full listing is under way", async () => {
    answer({ absent_held: 12, copies: 40, last_full_at: "" });
    open();
    const row = (await screen.findByText("Retirement held", { selector: "dt" })).nextElementSibling!;
    expect(row).toHaveTextContent(LINE);
    expect(row).not.toHaveTextContent("Last full listing");
    expect(row.querySelector("time")).toBeNull();
  });
});

describe("a source's exclusion list", () => {
  const doc = (source_uri: string, title: string) => ({
    source_uri,
    title,
    source_revision: "1",
    ingested_at: "2000-01-01 00:00:00",
    document_id: `id:${source_uri}`,
  });
  const entry = (n: number): KnowledgeSourceExclusion => ({
    source_uri: `drive/old-${n}.md`,
    document_id: `id-${n}`,
    title: `Old ${n}`,
  });
  /** A source added with a shared credential, which every reader of the namespace reads. */
  const SHARED: KnowledgeSourceDetail = {
    ...DETAIL,
    name: "decks",
    sync: { ...DETAIL.sync, status: "ok", error: "" },
    documents: [doc("drive/a.md", "Runbook"), doc("drive/b.md", "Pricing"), doc("drive/c.md", "")],
    exclusions: [],
  };
  /** A source assigned to a worker subject by another subject than the caller. */
  const ASSIGNED: KnowledgeSourceDetail = {
    ...DETAIL,
    name: "handbook",
    kind: "mcp",
    credential_mode: "worker",
    worker_subject: "sa:docs-sync",
    managed_by: "sa:host-control",
    reader: "wiki",
    created_by: "",
    config: {},
    items: [{ id: "space-1" }, { id: "space-2" }],
    max_documents: 500,
    uri_prefix: "source-doc:11111111-2222-4333-8444-000000000005:",
    documents: [],
    sync: { ...DETAIL.sync, status: "ok", error: "", last_synced_at: "2026-03-01T12:30:00+00:00" },
    exclusions: [entry(1)],
  };
  const ONLY =
    "Only sa:host-control, who assigned this source, or a platform administrator can change what it excludes.";

  function open(
    detail: KnowledgeSourceDetail,
    props: { caller?: SourceCaller; onShowDocuments?: (source: string) => void } = {},
  ) {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValueOnce(detail);
    const onChanged = vi.fn();
    const onClose = vi.fn();
    const view = render(
      <>
        <SourceDetailsDialog
          org="acme"
          namespace="docs"
          name={detail.name}
          noun="namespace"
          caller={ADMIN}
          onChanged={onChanged}
          onClose={onClose}
          {...props}
        />
        <ConfirmViewport />
        <ToastViewport />
      </>,
    );
    return { ...view, onChanged, onClose, user: userEvent.setup() };
  }
  const section = async (heading: string) =>
    (await screen.findByRole("heading", { name: heading })).closest("section") as HTMLElement;
  /** Presses a row's button, checks the confirm's words and answers it. */
  async function press(
    user: ReturnType<typeof userEvent.setup>,
    button: string,
    confirm: { title: string; message: string; answer: string },
  ) {
    await user.click(screen.getByRole("button", { name: button }));
    const dialog = await screen.findByRole("dialog", { name: confirm.title });
    expect(dialog).toHaveTextContent(confirm.message);
    await user.click(within(dialog).getByRole("button", { name: confirm.answer }));
  }
  const excludeAsk = (title: string, answer = "Exclude") => ({
    title: "Exclude this document from decks?",
    message: `${title} leaves search now and later syncs skip it. The source itself is not changed. You can let it back in from the source's details.`,
    answer,
  });

  beforeEach(() => {
    vi.mocked(api.excludeFromSource).mockReset();
    vi.mocked(api.excludeFromSource).mockResolvedValue({ name: "decks", excluded: 1, retired: [] });
  });
  afterEach(() => useStore.setState({ sessionExpired: false }));

  // Fails when a source that keeps a list and excludes nothing shows no section, a count
  // other than zero, or no empty line.
  it("a source with no exclusion says none is excluded", async () => {
    open(SHARED);
    const excluded = await section("Excluded");
    expect(excluded).toHaveTextContent("No document is excluded.");
    expect(excluded).toHaveTextContent("0 excluded");
    expect(within(excluded).queryByRole("listitem")).toBeNull();
  });

  // Fails when a long list is drawn whole at first, when a press adds more than a step,
  // when the button names another number than the entries it adds, or when an entry
  // prints no id under its title.
  it("the excluded documents are listed with their count, 50 at first", async () => {
    const { user } = open({ ...SHARED, exclusions: Array.from({ length: 110 }, (_, n) => entry(n)) });
    const excluded = await section("Excluded");
    expect(excluded).toHaveTextContent("110 excluded");
    expect(within(excluded).getAllByRole("listitem")).toHaveLength(50);
    const [first] = within(excluded).getAllByRole("listitem");
    expect(first).toHaveTextContent("Old 0");
    expect(first).toHaveTextContent("id-0");
    await user.click(within(excluded).getByRole("button", { name: "Show 50 more" }));
    expect(within(excluded).getAllByRole("listitem")).toHaveLength(100);
    await user.click(within(excluded).getByRole("button", { name: "Show 10 more" }));
    const rows = within(excluded).getAllByRole("listitem");
    expect(rows).toHaveLength(110);
    expect(within(excluded).queryByRole("button", { name: /^Show \d+ more$/ })).toBeNull();
    // The button left: the first entry it added has the focus.
    expect(rows[100]).toHaveFocus();
  });

  // Fails when the call names another address or a removal, when the excluded row stays
  // under Documents or is missing under Excluded, when a count does not follow, when the
  // list is not read again, or when the focus is left on a button that is gone.
  it("excluding a document sends its address, moves the row and the focus", async () => {
    const { user, onChanged, baseElement } = open(SHARED);
    const documents = await section("Documents");
    const excluded = await section("Excluded");
    expect(documents).toHaveTextContent("3 documents");
    expect(await axeViolations(baseElement)).toEqual([]);
    await press(user, "Exclude Runbook", excludeAsk("Runbook"));
    await waitFor(() => expect(within(excluded).getByRole("listitem")).toHaveTextContent("Runbook"));
    expect(api.excludeFromSource).toHaveBeenCalledTimes(1);
    expect(api.excludeFromSource).toHaveBeenCalledWith(
      { org: "acme", namespace: "docs" },
      "decks",
      { add: ["drive/a.md"] },
      null,
    );
    expect(within(excluded).getByRole("listitem")).toHaveTextContent("id:drive/a.md");
    expect(within(documents).queryByText("Runbook")).toBeNull();
    expect(documents).toHaveTextContent("2 documents");
    expect(excluded).toHaveTextContent("1 excluded");
    expect(onChanged).toHaveBeenCalledTimes(1);
    await waitFor(() => expect(screen.getByRole("button", { name: "Exclude Pricing" })).toHaveFocus());
    expect(await screen.findByText("Excluded Runbook. It left search.")).toBeInTheDocument();
    // The last row: no row follows it, so the heading takes the focus.
    await press(user, "Exclude drive/c.md", excludeAsk("drive/c.md"));
    await waitFor(() => expect(screen.getByRole("heading", { name: "Excluded" })).toHaveFocus());
    expect(excluded).toHaveTextContent("2 excluded");
    expect(documents).toHaveTextContent("1 documents");
    expect(onChanged).toHaveBeenCalledTimes(2);
    expect(await axeViolations(baseElement)).toEqual([]);
  });

  // Fails when letting a document back in is sent as an exclusion, when the entry stays,
  // when the document is drawn under Documents before a sync imported it, or when the
  // focus is left on a button that is gone.
  it("letting a document back in sends remove and drops the entry", async () => {
    const { user, onChanged } = open({ ...SHARED, exclusions: [entry(1), entry(2)] });
    const excluded = await section("Excluded");
    await press(user, "Let back in: Old 1", {
      title: "Let Old 1 back in?",
      message:
        "Loom requests a full sync of decks. The document is imported again when it runs, if the source still lists it.",
      answer: "Let back in",
    });
    await waitFor(() => expect(within(excluded).getAllByRole("listitem")).toHaveLength(1));
    expect(api.excludeFromSource).toHaveBeenCalledWith(
      { org: "acme", namespace: "docs" },
      "decks",
      { remove: ["drive/old-1.md"] },
      null,
    );
    expect(excluded).not.toHaveTextContent("Old 1");
    expect(excluded).toHaveTextContent("1 excluded");
    expect(await section("Documents")).toHaveTextContent("3 documents");
    expect(onChanged).toHaveBeenCalledTimes(1);
    await waitFor(() => expect(screen.getByRole("button", { name: "Let back in: Old 2" })).toHaveFocus());
    expect(await screen.findByText("Old 1 is let back in. A full sync of decks was requested.")).toBeInTheDocument();
    // The last entry: the heading takes the focus and the list reads as empty.
    await press(user, "Let back in: Old 2", {
      title: "Let Old 2 back in?",
      message: "Loom requests a full sync of decks.",
      answer: "Let back in",
    });
    await waitFor(() => expect(screen.getByRole("heading", { name: "Excluded" })).toHaveFocus());
    expect(excluded).toHaveTextContent("No document is excluded.");
  });

  // Fails when a refused exclusion moves the row, counts it, reads the list again or
  // loses the refusal's sentence.
  it("a refusal leaves both lists as they were", async () => {
    vi.mocked(api.excludeFromSource).mockRejectedValue(
      new ApiError({
        status: 422,
        code: "VALIDATION_FAILED",
        message: "the exclusion list holds at most 1000 documents",
        detail: { code: "VALIDATION_FAILED", reason: "list_full" },
      }),
    );
    const { user, onChanged } = open(SHARED);
    const documents = await section("Documents");
    await press(user, "Exclude Runbook", excludeAsk("Runbook"));
    expect(
      await screen.findByText("The exclusion list is full. Let a document back in first. Nothing was excluded."),
    ).toBeInTheDocument();
    expect(within(documents).getByText("Runbook")).toBeInTheDocument();
    expect(documents).toHaveTextContent("3 documents");
    expect(await section("Excluded")).toHaveTextContent("No document is excluded.");
    expect(onChanged).not.toHaveBeenCalled();
    // The pressed button is still there and takes a second press.
    expect(screen.getByRole("button", { name: "Exclude Runbook" })).not.toHaveAttribute("aria-disabled");
  });

  // Fails when a press that was not confirmed sends the exclusion.
  it("a cancelled confirm sends nothing", async () => {
    const { user, onChanged } = open(SHARED);
    await section("Excluded");
    await press(user, "Exclude Runbook", excludeAsk("Runbook", "Cancel"));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: /Exclude this document/ })).toBeNull());
    expect(api.excludeFromSource).not.toHaveBeenCalled();
    expect(onChanged).not.toHaveBeenCalled();
    expect(await section("Documents")).toHaveTextContent("3 documents");
  });

  // Fails when a reader is shown an exclusion control, when an administrator the server
  // refuses gets a working button or one that does not say who can change the list, or
  // when an ended session sends a call.
  it("a reader sees no exclusion control, and an administrator who may not use one sees why", async () => {
    // A reader who does not administer the place: Access is not drawn, and no row of
    // Overview offers Exclude.
    open({ ...SHARED, exclusions: [entry(1)] }, { caller: { ...READER, writer: true } });
    await screen.findByText("Runbook");
    expect(screen.queryByRole("heading", { name: "Excluded" })).toBeNull();
    expect(screen.queryByRole("button", { name: /^Exclude|^Let back in/ })).toBeNull();
    cleanup();
    // An assigned source, to an administrator who did not assign it.
    open(ASSIGNED);
    await section("Excluded");
    expect(screen.getByRole("button", { name: "Let back in: Old 1" })).toHaveAccessibleDescription(ONLY);
    cleanup();
    // An ended session: the manager's buttons wait for the sign-in.
    useStore.setState({ sessionExpired: true });
    const ended = open(SHARED);
    await section("Excluded");
    const button = screen.getByRole("button", { name: "Exclude Runbook" });
    expect(button).toHaveAttribute("aria-disabled", "true");
    expect(button).toHaveAccessibleDescription("Sign in again to use this.");
    await ended.user.click(button);
    expect(screen.queryByRole("dialog", { name: /Exclude this document/ })).toBeNull();
    expect(api.excludeFromSource).not.toHaveBeenCalled();
  });

  // Fails when a caller the server lets change an assigned source's list without
  // administering the place (a platform admin with a viewer's role, the subject that
  // assigned it) loses the Excluded list or its Let back in.
  it("an assigned source's list is shown to whoever may change it", async () => {
    const callers: SourceCaller[] = [
      { ...READER, platformAdmin: true },
      { ...READER, subject: "sa:host-control" },
    ];
    for (const caller of callers) {
      const { user } = open(ASSIGNED, { caller });
      const excluded = await section("Excluded");
      const letIn = within(excluded).getByRole("button", { name: "Let back in: Old 1" });
      expect(letIn).not.toHaveAttribute("aria-disabled");
      expect(screen.getAllByRole("heading", { level: 3 }).map((h) => h.textContent)).toEqual([
        "Overview",
        "Coverage",
        "Access",
      ]);
      await user.click(letIn);
      expect(await screen.findByRole("dialog", { name: /Let .* back in/ })).toBeInTheDocument();
      cleanup();
    }
  });

  // Fails when a source the server keeps no list for is offered a control the server
  // would refuse.
  it("a mirrored source and a registration show no exclusion control", async () => {
    open({ ...SHARED, access: "mirrored" });
    await screen.findByText("Runbook");
    expect(screen.queryByRole("heading", { name: "Excluded" })).toBeNull();
    expect(screen.queryByRole("button", { name: /^Exclude/ })).toBeNull();
    cleanup();
    open({ ...SHARED, kind: "mcp", credential_mode: "worker", items: [], config: {}, documents: [] });
    await screen.findByText("A worker source's documents are not shown.");
    expect(screen.queryByRole("heading", { name: "Excluded" })).toBeNull();
    expect(screen.queryByRole("button", { name: /^(Exclude|Let back in)/ })).toBeNull();
  });

  // Fails when a server a release behind, which sends no list, is shown an empty one or
  // a button for an op it does not serve.
  it("an answer without exclusions shows no section", async () => {
    const { exclusions: _none, ...older } = SHARED;
    open(older);
    await screen.findByText("Runbook");
    expect(screen.queryByRole("heading", { name: "Excluded" })).toBeNull();
    expect(screen.queryByRole("button", { name: /^Exclude/ })).toBeNull();
  });

  const UNREADABLE =
    "Loom cannot read this source's exclusion list, so the source is not synced. Excluding one of its documents writes the list again.";

  // Fails when a list the server cannot read is shown as an empty list or with a count
  // of zero: the source is not synced while it stays so.
  it("an unreadable list is not shown as empty", async () => {
    open({
      ...ASSIGNED,
      exclusions: [],
      sync: { ...ASSIGNED.sync, status: "blocked", reason: "exclusions_unreadable" },
    });
    let excluded = await section("Excluded");
    expect(excluded).toHaveTextContent(UNREADABLE);
    expect(excluded).not.toHaveTextContent("No document is excluded.");
    expect(excluded).not.toHaveTextContent("0 excluded");
    cleanup();
    open({ ...SHARED, sync: { ...SHARED.sync, status: "failed", error: "exclusions_unreadable" } });
    excluded = await section("Excluded");
    expect(excluded).toHaveTextContent(UNREADABLE);
    expect(excluded).not.toHaveTextContent("No document is excluded.");
    expect(excluded).not.toHaveTextContent("0 excluded");
  });

  // Fails when the mark of a turn that ran before the list was written again hides the
  // entries the server answered.
  it("an unreadable mark beside entries lists the entries", async () => {
    open({
      ...SHARED,
      exclusions: [entry(1)],
      sync: { ...SHARED.sync, status: "failed", error: "exclusions_unreadable" },
    });
    const excluded = await section("Excluded");
    expect(excluded).not.toHaveTextContent(UNREADABLE);
    expect(excluded).toHaveTextContent("1 excluded");
    expect(within(excluded).getByRole("button", { name: "Let back in: Old 1" })).toBeInTheDocument();
  });

  // Fails when the sentence stays after an exclusion wrote the list again, or the entry
  // that exclusion added is not listed.
  it("an exclusion from the dialog replaces the sentence with the entry it added", async () => {
    const { user } = open({ ...SHARED, sync: { ...SHARED.sync, status: "failed", error: "exclusions_unreadable" } });
    const excluded = await section("Excluded");
    expect(excluded).toHaveTextContent(UNREADABLE);
    await press(user, "Exclude Runbook", excludeAsk("Runbook"));
    await waitFor(() => expect(within(excluded).getByRole("listitem")).toHaveTextContent("Runbook"));
    expect(excluded).not.toHaveTextContent(UNREADABLE);
    expect(excluded).toHaveTextContent("1 excluded");
  });

  // Fails when a list a change of the details wrote again is shown as unreadable once it
  // is empty: the sync block read when the details opened still carries the mark.
  it("a list the details wrote again reads as empty once its last entry is let back in", async () => {
    const marked = { ...SHARED.sync, status: "failed", error: "exclusions_unreadable" };
    const letIn = (title: string) => ({
      title: `Let ${title} back in?`,
      message: "Loom requests a full sync of decks.",
      answer: "Let back in",
    });
    const { user } = open({ ...SHARED, sync: marked });
    let excluded = await section("Excluded");
    await press(user, "Exclude Runbook", excludeAsk("Runbook"));
    await waitFor(() => expect(within(excluded).getByRole("listitem")).toHaveTextContent("Runbook"));
    await press(user, "Let back in: Runbook", letIn("Runbook"));
    await waitFor(() => expect(within(excluded).queryByRole("listitem")).toBeNull());
    expect(excluded).toHaveTextContent("No document is excluded.");
    expect(excluded).toHaveTextContent("0 excluded");
    expect(excluded).not.toHaveTextContent(UNREADABLE);
    cleanup();
    // The mark beside an entry: letting that entry back in wrote the list too.
    const second = open({ ...SHARED, exclusions: [entry(1)], sync: marked });
    excluded = await section("Excluded");
    await press(second.user, "Let back in: Old 1", letIn("Old 1"));
    await waitFor(() => expect(within(excluded).queryByRole("listitem")).toBeNull());
    expect(excluded).toHaveTextContent("No document is excluded.");
    expect(excluded).not.toHaveTextContent(UNREADABLE);
  });

  // Fails when a document whose address the list holds already is listed twice after it
  // is excluded again: the server keeps the entry it holds.
  it("excluding a document the list already holds adds no second entry", async () => {
    const held = { source_uri: "drive/a.md", document_id: "upstream-a", title: "Runbook (old title)" };
    const { user } = open({ ...SHARED, exclusions: [held] });
    const excluded = await section("Excluded");
    const documents = await section("Documents");
    await press(user, "Exclude Runbook", excludeAsk("Runbook"));
    await waitFor(() => expect(within(documents).queryByText("Runbook")).toBeNull());
    expect(within(excluded).getAllByRole("listitem")).toHaveLength(1);
    expect(excluded).toHaveTextContent("Runbook (old title)");
    expect(excluded).toHaveTextContent("upstream-a");
    expect(excluded).toHaveTextContent("1 excluded");
  });

  /** The value cell of the details row under `label`. */
  const row = (label: string) => screen.getByText(label, { selector: "dt" }).nextElementSibling as HTMLElement;

  // Fails when an assigned source's details hide what every reader of its namespace is
  // answered, print an item as "undefined", or leave its last sync without the badge its
  // list row shows.
  it("an assigned source's details name who syncs it, what it reads and where its copies are stored", async () => {
    const { baseElement } = open(ASSIGNED);
    await section("Excluded");
    expect(row("Assigned to")).toHaveTextContent("sa:docs-sync");
    expect(row("Reader")).toHaveTextContent("wiki");
    expect([...row("Reads").querySelectorAll("li")].map((li) => li.textContent)).toEqual(["space-1", "space-2"]);
    expect(row("Document limit")).toHaveTextContent("500");
    expect(row("Assigned by")).toHaveTextContent("sa:host-control");
    expect(row("Address prefix")).toHaveTextContent("source-doc:11111111-2222-4333-8444-000000000005:");
    const labels = [...baseElement.querySelectorAll("dt")].map((dt) => dt.textContent);
    expect(labels.slice(labels.indexOf("Assigned to"), labels.indexOf("Last sync") + 1)).toEqual([
      "Assigned to",
      "Reader",
      "Reads",
      "Document limit",
      "Assigned by",
      "Address prefix",
      "Last sync",
    ]);
    expect(labels).not.toContain("Added by");
    expect(row("Last sync")).toHaveTextContent("Synced");
    expect(row("Last sync").querySelector("time")).toHaveAttribute("datetime", "2026-03-01T12:30:00.000Z");
    expect(screen.queryByText("Not shown for worker sources")).toBeNull();
    expect(baseElement).not.toHaveTextContent("undefined");
    expect(await axeViolations(baseElement)).toEqual([]);
    cleanup();
    // No limit and no prefix: "None", and no row for a field the server did not send.
    const { uri_prefix: _none, ...older } = ASSIGNED;
    open({ ...older, max_documents: 0, items: Array.from({ length: 53 }, (_, n) => ({ id: `space-${n}` })) });
    await section("Excluded");
    expect(row("Document limit")).toHaveTextContent("None");
    expect(screen.queryByText("Address prefix")).toBeNull();
    expect(row("Reads").querySelectorAll("li")).toHaveLength(50);
    expect(within(row("Reads")).getByRole("button", { name: "Show 3 more" })).toBeInTheDocument();
  });

  // Fails when an assigned source's details list no way to its documents where the page
  // lists them, offer one where it does not, or call the page before the dialog closed.
  it("an assigned source sends its reader to the Library", async () => {
    const onShowDocuments = vi.fn();
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValue(ASSIGNED);
    function Host() {
      const [shown, setShown] = useState(true);
      return shown ? (
        <SourceDetailsDialog
          org="acme"
          namespace="docs"
          name="handbook"
          noun="namespace"
          caller={ADMIN}
          onChanged={() => {}}
          onShowDocuments={onShowDocuments}
          onClose={() => setShown(false)}
        />
      ) : null;
    }
    render(<Host />);
    const user = userEvent.setup();
    const documents = await section("Documents");
    expect(documents).toHaveTextContent("This source's documents are listed in Documents.");
    expect(documents).not.toHaveTextContent("A worker source's documents are not shown.");
    expect(documents).not.toHaveTextContent("0 documents");
    await user.click(within(documents).getByRole("button", { name: "Show its documents" }));
    await waitFor(() => expect(onShowDocuments).toHaveBeenCalledWith("handbook"));
    expect(onShowDocuments).toHaveBeenCalledTimes(1);
    expect(screen.queryByRole("dialog", { name: "handbook" })).toBeNull();
    cleanup();
    // A place that lists no documents of its own (a repository's card).
    open(ASSIGNED);
    expect(await section("Documents")).toHaveTextContent("A worker source's documents are not shown.");
    expect(screen.queryByRole("button", { name: "Show its documents" })).toBeNull();
    // Closing it any other way sends nobody anywhere.
    expect(onShowDocuments).toHaveBeenCalledTimes(1);
  });
});

describe("Excluded: exclusion rules beside the restorable exclusions", () => {
  const RULE = (over: Partial<RuleOut>): RuleOut => ({
    rule_id: "r_14",
    kind: "title_contains",
    value: { text: "[privileged]" },
    note: "",
    created_by: "ana@acme.com",
    created_at: "2026-12-03T10:00:00Z",
    removed: 2,
    excluded: 0,
    unchecked: 0,
    pending_change: "",
    ...over,
  });
  const GOVERNED: KnowledgeSourceDetail = {
    ...DETAIL,
    name: "board-calls",
    kind: "recording",
    sync: { ...DETAIL.sync, status: "ok", error: "" },
    documents: [],
    exclusions: [{ source_uri: "zoom/prep", document_id: "id-prep", title: "Board prep" }],
    rule_counts: { title_contains: 1, document: 1, participant: 1 },
    rules: [
      RULE({ rule_id: "r_15", kind: "document", value: { address: "zoom/old" }, note: "Old call", removed: 1 }),
      RULE({}),
      RULE({ rule_id: "r_9", kind: "unreadable", value: {}, created_by: "", removed: 0 }),
    ],
  };
  function open(detail: KnowledgeSourceDetail, caller: SourceCaller = ADMIN) {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValue(detail);
    render(
      <>
        <SourceDetailsDialog
          org="acme"
          namespace="legal"
          name={detail.name}
          noun="namespace"
          caller={caller}
          onChanged={() => {}}
          onClose={() => {}}
        />
        <ConfirmViewport />
      </>,
    );
    return userEvent.setup();
  }
  const excluded = async () =>
    (await screen.findByRole("heading", { name: "Excluded" })).closest("section") as HTMLElement;

  // Fails when a rule is missing from the one list, when the rows leave their order
  // (restorable, then rules by number, then documents deleted for good), when a row loses
  // its badge or its undo, or when a rule's value reaches the list without its words.
  it("an admin sees the restorable entry, then every rule by number with its undo", async () => {
    open(GOVERNED);
    const list = await excluded();
    const rows = within(list).getAllByRole("listitem");
    expect(rows.map((r) => r.textContent)).toEqual([
      expect.stringMatching(/^Board prep.*RestorableLet back in$/),
      "Rule r_9 · A rule Loom couldn't readnothing deleted yetOpen the rule",
      "Rule r_14 · Title contains '[privileged]'2 deleted for goodOpen the rule",
      "Old callDeleted for goodon Dec 3, 2026Open the rule",
    ]);
    expect(list).toHaveTextContent("4 excluded");
    expect(within(rows[0]!).getByRole("button", { name: "Let back in: Board prep" })).toBeInTheDocument();
  });

  // Fails when Open the rule opens anything but Privacy and retention…, or the focus does
  // not land on that rule's Remove…, where the undo is.
  it("Open the rule opens Privacy and retention… at the rule's Remove…", async () => {
    const user = open(GOVERNED);
    await user.click(within(await excluded()).getByRole("button", { name: "Open the rule: r_14" }));
    const dialog = await screen.findByRole("dialog", { name: "Privacy and retention" });
    const remove = await within(dialog).findByRole("button", {
      name: "Remove rule r_14: Title contains '[privileged]'",
    });
    await waitFor(() => expect(remove).toHaveFocus());
  });

  // Fails when a document deleted for good is listed by its rule's number instead of its
  // title, leaves its place after the other rules, newest first, loses its date, badge or
  // undo, a rule added without a note shows nothing where its address belongs, or a held
  // copy's row says something its hold's release makes false.
  it("documents deleted for good follow the other rules, newest first, titled by their note", async () => {
    const user = open({
      ...GOVERNED,
      exclusions: [],
      rules: [
        RULE({ rule_id: "r_16", kind: "document", value: { address: "zoom/cli" }, note: "", removed: 1 }),
        RULE({
          rule_id: "r_17",
          kind: "document",
          value: { address: "zoom/board" },
          note: "Board prep · 2026-11-04 15:00 UTC",
          created_at: "2026-12-05T09:00:00Z",
          removed: 1,
        }),
        RULE({}),
        RULE({
          rule_id: "r_18",
          kind: "document",
          value: { address: "zoom/held" },
          note: "Legal sync",
          created_at: "2026-12-04T09:00:00Z",
          removed: 0,
        }),
      ],
    });
    const rows = within(await excluded()).getAllByRole("listitem");
    expect(rows.map((r) => r.textContent)).toEqual([
      "Rule r_14 · Title contains '[privileged]'2 deleted for goodOpen the rule",
      "Board prep · 2026-11-04 15:00 UTCDeleted for goodon Dec 5, 2026Open the rule",
      "Legal syncDeleted for goodonce no legal hold covers it · added on Dec 4, 2026Open the rule",
      "zoom/cliDeleted for goodon Dec 3, 2026Open the rule",
    ]);
    expect(within(rows[3]!).getByText("zoom/cli")).toHaveClass("font-mono");
    expect(within(rows[1]!).getByText("Board prep · 2026-11-04 15:00 UTC")).not.toHaveClass("font-mono");
    await user.click(
      within(rows[1]!).getByRole("button", { name: "Open the rule: Board prep · 2026-11-04 15:00 UTC" }),
    );
    const dialog = await screen.findByRole("dialog", { name: "Privacy and retention" });
    const remove = await within(dialog).findByRole("button", {
      name: "Remove rule r_17: Board prep · 2026-11-04 15:00 UTC",
    });
    await waitFor(() => expect(remove).toHaveFocus());
  });

  // Fails when a server that sends no rule text leaves the admin without the number of
  // rules, or when a reader who is not an admin is shown the Excluded list at all.
  it("an admin sent no rule text reads the number of rules, and a viewer sees no Excluded list", async () => {
    open({ ...GOVERNED, rules: null });
    const list = await excluded();
    expect(list).toHaveTextContent("Board prep");
    expect(list).toHaveTextContent("3 exclusion rules");
    expect(list).not.toHaveTextContent("[privileged]");
    expect(list).not.toHaveTextContent("Old call");
    expect(within(list).queryByRole("button", { name: /^Open the rule/ })).toBeNull();
    cleanup();
    open({ ...GOVERNED, rules: null }, READER);
    await screen.findByRole("heading", { name: "Overview" });
    expect(screen.queryByRole("heading", { name: "Excluded" })).toBeNull();
    expect(document.body).not.toHaveTextContent("Board prep");
  });

  // Fails when a source with neither exclusions nor rules does not say none is excluded,
  // or the unreadable list's line hides the rules.
  it("says none is excluded only when every group is empty, and lists rules beside an unreadable list", async () => {
    open({ ...GOVERNED, exclusions: [], rules: [], rule_counts: {} });
    expect(await excluded()).toHaveTextContent("No document is excluded.");
    cleanup();
    open({ ...GOVERNED, exclusions: [], sync: { ...GOVERNED.sync, status: "failed", error: "exclusions_unreadable" } });
    const list = await excluded();
    expect(list).toHaveTextContent("Loom cannot read this source's exclusion list");
    expect(list).toHaveTextContent("Rule r_14 · Title contains '[privileged]'");
    expect(list).not.toHaveTextContent("No document is excluded.");
  });
});

describe("Excluded: a Slack source's opt-out reaction", () => {
  const SLACK: KnowledgeSourceDetail = {
    ...DETAIL,
    name: "eng-chat",
    kind: "slack",
    sync: { ...DETAIL.sync, status: "ok", error: "" },
    documents: [],
    exclusions: [],
    rule_counts: {},
    rules: [],
    channels: [{ id: "C0123ABCD", name: "design", status: "ok", read_from: "2026-12-01T00:00:00Z" }],
    notice: "Loom now reads the public messages of this channel.",
    optout_reaction: "no_entry_sign",
  };
  function open(detail: KnowledgeSourceDetail, caller: SourceCaller = ADMIN) {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValue(detail);
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="eng"
        name={detail.name}
        noun="namespace"
        caller={caller}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
    return userEvent.setup();
  }
  const excluded = async () =>
    (await screen.findByRole("heading", { name: "Excluded" })).closest("section") as HTMLElement;

  const OPTOUT_LINE =
    "To leave out your messages, add the :no_entry_sign: reaction to a message, or to the first message of its thread.";

  // Fails when the reaction is missing from Excluded, counted as nothing, or offered to a
  // viewer as a setting, or when the line that tells every reader how to leave out their
  // messages is missing.
  it("lists the reaction last, with Open the setting for an admin only", async () => {
    open(SLACK);
    const list = await excluded();
    const rows = within(list).getAllByRole("listitem");
    expect(rows.map((r) => r.textContent)).toEqual(["Threads with the :no_entry_sign: reactionOpen the setting"]);
    expect(list).toHaveTextContent("1 excluded");
    expect(list).not.toHaveTextContent("No document is excluded.");
    expect(screen.queryByText(/Opt-out reaction/)).toBeNull();
    expect(screen.getByText(OPTOUT_LINE)).toBeInTheDocument();
    cleanup();

    // A viewer sees no Excluded list, and reads the reaction in Overview.
    open({ ...SLACK, rules: null }, READER);
    const overview = (await screen.findByRole("heading", { name: "Overview" })).closest("section") as HTMLElement;
    expect(overview).toHaveTextContent(OPTOUT_LINE);
    expect(screen.queryByRole("heading", { name: "Excluded" })).toBeNull();
    expect(screen.queryByRole("button", { name: /^Open the setting/ })).toBeNull();
    cleanup();

    open({ ...SLACK, optout_reaction: "" });
    const none = await excluded();
    expect(none).toHaveTextContent("No document is excluded.");
    expect(none).not.toHaveTextContent("reaction");
    expect(screen.queryByText(/To leave out your messages/)).toBeNull();
  });

  // Fails when Open the setting opens anything but Privacy and retention… with the
  // reaction field focused.
  it("Open the setting opens Privacy and retention… at the reaction field", async () => {
    const user = open(SLACK);
    await user.click(
      within(await excluded()).getByRole("button", {
        name: "Open the setting: Threads with the :no_entry_sign: reaction",
      }),
    );
    const dialog = await screen.findByRole("dialog", { name: "Privacy and retention" });
    const field = await within(dialog).findByRole("textbox", { name: "Opt-out reaction (emoji name)" });
    await waitFor(() => expect(field).toHaveFocus());
  });

  // Fails when the opt-out row leaves a control unnamed or breaks an axe rule.
  it("has no axe violations with the opt-out row", async () => {
    open(SLACK);
    await excluded();
    expect(await axeViolations(document.body)).toEqual([]);
  });
});

describe("SourceDetailsDialog: Privacy and retention", () => {
  const PENDING = {
    id: "pc_31",
    cause: "retention",
    deletes_at: "2026-12-13T14:00:00Z",
    documents: 214,
    by_type: { meeting_transcript: 214 },
  };
  const open = (caller: SourceCaller, over: Partial<KnowledgeSourceDetail> = {}) => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValue({ ...DETAIL, ...over });
    render(
      <SourceDetailsDialog
        org="acme"
        namespace="docs"
        name="design-docs"
        noun="namespace"
        caller={caller}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
  };
  const summary = async () =>
    (await screen.findByRole("heading", { name: "Privacy and retention" })).closest("section")!;
  afterEach(() => vi.useRealTimers());

  // Fails when the summary leaves out the retention, a pending deletion's count and time,
  // the effective retention or the cascade, or is shown to a viewer.
  it("summarises the retention for an admin, and shows a viewer none", async () => {
    vi.useFakeTimers({ toFake: ["Date"], now: Date.parse("2026-12-13T13:02:00Z") });
    const governed = {
      retention_days: 30,
      retention_scope: "discussions",
      effective_retention: { days: 7, owner: "namespace" as const, clock: "ingest_time" as const },
      pending_changes: [PENDING],
      cascade: { retired: 37, deleted: 12, kept: 5 },
    };
    open(ADMIN, governed);
    const s = await summary();
    expect(s).toHaveTextContent("Retention: 30 days after each document's last change, for meeting transcripts");
    expect(s).toHaveTextContent("Namespace retention deletes documents 7 days after they were added.");
    expect(s).toHaveTextContent("214 meeting transcripts will be deleted at 14:00 UTC (in 58 min).");
    expect(s).toHaveTextContent("Decisions after removals: 37 retired · 12 deleted for good · 5 kept by a person");
    expect(within(s).getByRole("button", { name: "Privacy and retention…" })).toBeInTheDocument();
    cleanup();

    open(READER, governed);
    await screen.findByRole("heading", { name: "Overview" });
    expect(screen.queryByRole("heading", { name: "Privacy and retention" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Privacy and retention…" })).toBeNull();
  });

  // Fails when values Loom could not read are shown as saved, or a source whose copies live
  // elsewhere is given a retention summary.
  it("shows no saved value it could not read, and no summary for a mirrored source", async () => {
    open(ADMIN, { retention_days: 0, retention_unreadable: true });
    const s = await summary();
    expect(s).toHaveTextContent("Loom couldn't read this source's retention settings");
    expect(s).not.toHaveTextContent("No retention");
    cleanup();
    open(ADMIN, { access: "mirrored", retention_days: 0 });
    await screen.findByRole("heading", { name: "Documents" });
    expect(screen.queryByRole("heading", { name: "Privacy and retention" })).toBeNull();
  });

  // Fails when the admin's link opens nothing, or closes the details it was opened from.
  it("opens Privacy and retention… over the details", async () => {
    open(ADMIN, { retention_days: 30, retention_scope: "discussions" });
    const user = userEvent.setup();
    await user.click(within(await summary()).getByRole("button", { name: "Privacy and retention…" }));
    expect(await screen.findByRole("dialog", { name: "Privacy and retention" })).toBeInTheDocument();
    // The details stay open under it.
    expect(screen.getAllByRole("dialog", { hidden: true })).toHaveLength(2);
  });
});

describe("the details' sections by role", () => {
  const open = (caller: SourceCaller, over: Partial<KnowledgeSourceDetail> = {}) => {
    vi.mocked(api.inspectKnowledgeSource).mockResolvedValue({ ...DETAIL, ...over });
    return render(
      <SourceDetailsDialog
        org="acme"
        namespace="docs"
        name="design-docs"
        noun="namespace"
        caller={caller}
        onChanged={() => {}}
        onClose={() => {}}
      />,
    );
  };
  const sectionHeadings = () => screen.getAllByRole("heading", { level: 3 }).map((h) => h.textContent ?? "");

  // Fails when a viewer is shown a section kept for the place's administrator, or a
  // Coverage control.
  it("a viewer sees Overview and Coverage, with the progress line alone", async () => {
    const { baseElement } = open(READER);
    await screen.findByRole("heading", { name: "Overview" });
    expect(sectionHeadings()).toEqual(["Overview", "Coverage"]);
    for (const name of ["Overview", "Coverage"]) expect(screen.getByRole("region", { name })).toBeInTheDocument();
    const coverage = screen.getByRole("region", { name: "Coverage" });
    // A server without the field sends no progress.
    expect(within(coverage).getByText("Progress", { selector: "dt" }).nextElementSibling).toHaveTextContent("—");
    expect(within(coverage).queryByRole("button")).toBeNull();
    // The documents stay in Overview.
    expect(within(screen.getByRole("region", { name: "Overview" })).getByText("Runbook")).toBeInTheDocument();
    expect(await axeViolations(baseElement)).toEqual([]);
  });

  // Fails when a section leaves its place in the order, or an empty section says nothing.
  it("an admin sees every section in order, each saying when it has nothing yet", async () => {
    const { baseElement } = open(ADMIN, { progress: { summary: "1,200 of 3,000 files read" } });
    await screen.findByRole("heading", { name: "Overview" });
    expect(sectionHeadings()).toEqual(["Overview", "Coverage", "Contract", "Access", "Content", "Jobs"]);
    expect(screen.getByRole("region", { name: "Coverage" })).toHaveTextContent("1,200 of 3,000 files read");
    expect(screen.getByRole("region", { name: "Contract" })).toHaveTextContent(
      "No contract details for this source yet.",
    );
    expect(screen.getByRole("region", { name: "Content" })).toHaveTextContent(
      "No file of this source waits for a regression suite.",
    );
    expect(screen.getByRole("region", { name: "Jobs" })).toHaveTextContent(
      "No imports or retries for this source yet.",
    );
    expect(screen.getByRole("region", { name: "Access" })).toHaveTextContent("Who reads");
    expect(await axeViolations(baseElement)).toEqual([]);
  });
});
