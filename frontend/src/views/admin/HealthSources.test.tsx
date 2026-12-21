import userEvent from "@testing-library/user-event";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../../test/rtl";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { MyNamespaceEntry } from "../../api";
import {
  listKnowledgeSources,
  listLiveSources,
  listOrgSources,
  LIVE_SOURCES_MAX,
  syncKnowledgeSourceNow,
  type OrgLiveRow,
  type OrgSourcePage,
  type OrgSourceRow,
} from "../../api/knowledgeSources";
import { toast, toastError } from "../../components/Toast";
import { ListTime } from "../../components/ui/ListTime";
import { ApiError } from "../../lib/errors";
import type { KnowledgeSource, KnowledgeSourceRate } from "../../lib/knowledgeSources";
import { listTime, listTimeTitle } from "../../lib/format";
import { LIVE_COLUMNS, outcomeWord, STATE_WORDS, SYNCED_COLUMNS } from "../../lib/sourceHealthWords";
import { useStore } from "../../lib/state";
import { administered } from "./administered";
import { HealthSources, NS_PAGE } from "./HealthSources";

vi.mock("../../api/knowledgeSources", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api/knowledgeSources")>()),
  listOrgSources: vi.fn(),
  listKnowledgeSources: vi.fn(),
  listLiveSources: vi.fn(),
  syncKnowledgeSourceNow: vi.fn(),
}));
vi.mock("../../components/Toast", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../components/Toast")>()),
  toast: vi.fn(),
  toastError: vi.fn(),
}));

const NOW = Date.now();
const ago = (ms: number) => new Date(NOW - ms).toISOString();
const ahead = (ms: number) => new Date(NOW + ms).toISOString().replace(/\.\d+Z$/, "Z");

const rate = (over: Partial<KnowledgeSourceRate>): KnowledgeSourceRate => ({
  state: "ok",
  declared_rps: null,
  learned_rps: null,
  rate_rps: null,
  paused_until: "",
  rate_limited_24h: 0,
  ...over,
});

const synced = (over: Partial<OrgSourceRow> = {}): OrgSourceRow => ({
  namespace: "team-a",
  name: "handbook",
  kind: "gdrive",
  state: "current",
  last_synced_at: ago(10 * 60_000),
  lag_bound_s: 3 * 3600,
  detail: "",
  rate: null,
  can_retry: true,
  ...over,
});

const live = (over: Partial<OrgLiveRow> = {}): OrgLiveRow => ({
  namespace: "team-a",
  name: "warehouse",
  engine: "clickhouse",
  breaker: "closed",
  opened_at: null,
  outcomes_24h: { searched: 12 },
  org_cap: 4,
  ...over,
});

const page = (over: Partial<OrgSourcePage> = {}): OrgSourcePage => ({ sources: [], live: [], next: null, ...over });

/** Answers each table's read from its own function of the request. */
function answer(
  sources: (body: Parameters<typeof listOrgSources>[0]) => OrgSourcePage | Promise<OrgSourcePage>,
  lives: (body: Parameters<typeof listOrgSources>[0]) => OrgSourcePage | Promise<OrgSourcePage> = () =>
    page({ live: [live()] }),
) {
  vi.mocked(listOrgSources).mockImplementation(async (body) => (body.rows === "live" ? lives(body) : sources(body)));
}

const orgCalls = (rows: "synced" | "live") => vi.mocked(listOrgSources).mock.calls.filter(([b]) => b.rows === rows);
const syncedTable = () => screen.findByRole("table", { name: "Synced sources" });
const liveTable = () => screen.findByRole("table", { name: "Live sources" });
const headers = (table: HTMLElement) =>
  within(table)
    .getAllByRole("columnheader")
    .map((h) => h.textContent);
/** The row of `table` that shows `text`, found again on each try: a table the tab draws again
 *  (a fallback to the namespace path) is a new element. */
function rowOf(table: "Synced sources" | "Live sources", text: string): Promise<HTMLElement> {
  return waitFor(() => {
    const row = within(screen.getByRole("table", { name: table }))
      .getByText(text)
      .closest("tr");
    if (!row) throw new Error(`no row for ${text}`);
    return row;
  });
}
const cellsOf = (row: HTMLElement) => within(row).getAllByRole("cell");
/** Each cell's text, without the column label the table repeats in it for a narrow screen. */
const cells = (row: HTMLElement) =>
  cellsOf(row).map((cell, i) => {
    const label = (row.closest("table")?.querySelectorAll("th")[i]?.textContent ?? "").trim();
    const text = cell.textContent ?? "";
    return label && text.startsWith(label) ? text.slice(label.length) : text;
  });
const tick = () =>
  act(async () => {
    await vi.advanceTimersByTimeAsync(30_000);
  });

const grant = (namespace: string): MyNamespaceEntry => ({
  namespace,
  role: "admin",
  status: "active",
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
});

function asOrgAdmin() {
  useStore.setState({
    identity: { org: "acme", namespace: "team-a", agent: "loom-ui" },
    whoami: { authenticated: true, subject: "o@example.com", org: "acme", roles: ["ORG_ADMIN"] },
    myNamespaces: [],
  });
}

function asNamespaceAdmin(namespaces: string[]) {
  useStore.setState({
    identity: { org: "acme", namespace: namespaces[0] ?? "team-a", agent: "loom-ui" },
    whoami: { authenticated: true, subject: "n@example.com", org: "acme", roles: ["USER"] },
    myNamespaces: namespaces.map(grant),
  });
}

/** One `knowledge.source.list` entry, of the fields the tab reads. */
const entry = (name: string, sync: Record<string, unknown>, rate?: KnowledgeSourceRate | null) =>
  ({
    name,
    kind: "gdrive",
    sync: { last_synced_at: "", status: "ok", error: "", ...sync },
    rate,
  }) as unknown as KnowledgeSource;

afterEach(() => {
  cleanup();
  vi.useRealTimers();
  vi.clearAllMocks();
  useStore.setState({ whoami: null, identity: null, myNamespaces: null });
});

describe("HealthSources for an org admin", () => {
  beforeEach(asOrgAdmin);

  // Fails when a column is added for a field already shown, or a cell reads another field.
  it("draws each table's columns and every synced and live cell", async () => {
    const until = ahead(20 * 60_000);
    answer(() =>
      page({
        sources: [
          synced({ name: "handbook", rate: rate({ state: "ok", learned_rps: 0.8333 }) }),
          synced({
            name: "faq",
            state: "behind",
            last_synced_at: null,
            rate: rate({ state: "paused", paused_until: until }),
          }),
          synced({
            name: "notes",
            state: "paused",
            lag_bound_s: null,
            rate: rate({ state: "throttled", rate_limited_24h: 7 }),
          }),
        ],
      }),
    );
    render(<HealthSources />);
    expect(headers(await syncedTable())).toEqual([...SYNCED_COLUMNS]);
    expect(headers(await liveTable())).toEqual([...LIVE_COLUMNS]);
    expect(orgCalls("synced")[0][0]).toEqual({ org: "acme", rows: "synced", page_size: 50 });
    expect(orgCalls("live")[0][0]).toEqual({ org: "acme", rows: "live", page_size: 50 });

    const handbook = cells(await rowOf("Synced sources", "handbook"));
    expect(handbook).toEqual([
      "team-a",
      "handbook",
      "Google Drive",
      STATE_WORDS.current,
      expect.stringContaining(listTime(ago(10 * 60_000))),
      "3h 0m",
      "0.83 req/s",
    ]);
    const faq = cells(await rowOf("Synced sources", "faq"));
    expect(faq[3]).toContain(STATE_WORDS.behind);
    expect(faq[4]).toContain("never");
    expect(faq[5]).toBe("3h 0m · past its bound");
    // A pause's end reads as the same list time the Library and the source's Overview draw.
    const { container } = render(<ListTime time={until} quiet />);
    expect(faq[6]).toBe(`Paused until ${container.textContent}`);
    const notes = cells(await rowOf("Synced sources", "notes"));
    expect(notes[3]).toContain(STATE_WORDS.paused);
    expect(notes[5]).toBe("—");
    expect(notes[6]).toContain("Throttled · 7 in 24 h");

    const warehouse = cells(await rowOf("Live sources", "warehouse"));
    expect(warehouse).toEqual(["team-a", "warehouse", "clickhouse", "Closed", "searched 12"]);
    expect(screen.getByText("This org may run 4 live legs at once across the deployment.")).toBeInTheDocument();
    expect(
      screen.getByText("Sources with a live read in the last 24 hours or a breaker change in the last 7 days."),
    ).toBeInTheDocument();
  });

  it("cuts a long last error at 120 characters behind Show all, and draws markup as text", async () => {
    const long = `${"a".repeat(120)}${"b".repeat(180)}`;
    answer(() =>
      page({
        sources: [
          synced({ name: "long", state: "not_syncing", detail: long }),
          synced({ name: "marked", state: "not_syncing", detail: "<b>x</b>" }),
          synced({ name: "quiet" }),
        ],
      }),
    );
    render(<HealthSources />);
    const state = cellsOf(await rowOf("Synced sources", "long"))[3];
    expect(state).toHaveTextContent(`${STATE_WORDS.not_syncing}${"a".repeat(120)}…`);
    const more = within(state).getByText("Show all");
    expect(more.closest("details")).not.toHaveAttribute("open");
    expect(more.closest("details")).toHaveTextContent("b".repeat(180));
    const marked = cellsOf(await rowOf("Synced sources", "marked"))[3];
    expect(within(marked).getByText("<b>x</b>")).toBeInTheDocument();
    expect(marked.querySelector("b")).toBeNull();
    expect(within(cellsOf(await rowOf("Synced sources", "quiet"))[3]).queryByText("Show all")).toBeNull();
  });

  // Fails when a status whose tip names the remedy shows its raw code or the upstream's
  // words, or another status loses its detail line.
  it("words a remedy status or a rate limit as its badge and tip in place of the detail", async () => {
    const until = ahead(3600_000);
    const action = "Ask an admin of the upstream account to turn the API back on.";
    answer(() =>
      page({
        sources: [
          synced({
            name: "off",
            state: "not_syncing",
            status: "upstream_disabled",
            detail: "the upstream API is turned off (accessnotconfigured)",
            disabled: { reason: "accessnotconfigured", action, at: ago(60_000) },
          }),
          synced({
            name: "budget",
            state: "not_syncing",
            status: "upstream_budget_unavailable",
            detail: "upstream_budget_unavailable",
          }),
          synced({
            name: "limited",
            state: "paused",
            status: "rate_limited",
            detail: "rate_limited",
            rate: rate({ state: "paused", paused_until: until }),
          }),
          synced({ name: "failing", state: "not_syncing", status: "failed", detail: "http_500" }),
          synced({ name: "older", state: "not_syncing", detail: "http_502" }),
        ],
      }),
    );
    render(<HealthSources />);
    const headerRow = await syncedTable();
    expect(headers(headerRow)).toEqual(SYNCED_COLUMNS);
    const off = cells(await rowOf("Synced sources", "off"))[3];
    expect(off).toBe(`${STATE_WORDS.not_syncing}Upstream API turned off${action}`);
    const budget = cells(await rowOf("Synced sources", "budget"))[3];
    expect(budget).toContain("Waiting to sync");
    expect(budget).not.toContain("upstream_budget_unavailable");
    const limited = cells(await rowOf("Synced sources", "limited"))[3];
    expect(limited).toContain("Rate limited");
    expect(limited).toContain(listTimeTitle(until));
    expect(limited).not.toContain("rate_limited");
    expect(cells(await rowOf("Synced sources", "failing"))[3]).toBe(`${STATE_WORDS.not_syncing}http_500`);
    // An older server's row carries no status: its detail line stays.
    expect(cells(await rowOf("Synced sources", "older"))[3]).toBe(`${STATE_WORDS.not_syncing}http_502`);
  });

  it("pages with Next and Previous, each reading its own cursor", async () => {
    answer((body) =>
      body.cursor === "c2"
        ? page({ sources: [synced({ name: "second" })] })
        : page({
            sources: [synced({ name: "first" })],
            next: { op: "knowledge.source.list_org", arguments: { org: "acme", rows: "synced", cursor: "c2" } },
          }),
    );
    render(<HealthSources />);
    await rowOf("Synced sources", "first");
    const pager = screen.getByRole("navigation", { name: "Pages of synced sources" });
    expect(within(pager).getByRole("button", { name: "Previous" })).toBeDisabled();
    await userEvent.click(within(pager).getByRole("button", { name: "Next" }));
    await rowOf("Synced sources", "second");
    expect(orgCalls("synced").at(-1)?.[0]).toEqual({ org: "acme", rows: "synced", page_size: 50, cursor: "c2" });
    expect(within(pager).getByText("Page 2")).toBeInTheDocument();
    await userEvent.click(within(pager).getByRole("button", { name: "Previous" }));
    await rowOf("Synced sources", "first");
    expect(orgCalls("synced").at(-1)?.[0]).toEqual({ org: "acme", rows: "synced", page_size: 50 });
  });

  // Fails when another org is read with the cursor of the org shown before.
  it("starts another org on its first page, without the last org's cursor", async () => {
    answer((body) => {
      if (body.org === "globex") return page({ sources: [synced({ name: "theirs" })] });
      return body.cursor === "c2"
        ? page({ sources: [synced({ name: "second" })] })
        : page({
            sources: [synced({ name: "first" })],
            next: { op: "knowledge.source.list_org", arguments: { org: "acme", rows: "synced", cursor: "c2" } },
          });
    });
    render(<HealthSources />);
    await rowOf("Synced sources", "first");
    const pager = screen.getByRole("navigation", { name: "Pages of synced sources" });
    await userEvent.click(within(pager).getByRole("button", { name: "Next" }));
    await rowOf("Synced sources", "second");
    act(() => {
      useStore.setState({
        identity: { org: "globex", namespace: "team-a", agent: "loom-ui" },
        whoami: { authenticated: true, subject: "o@example.com", org: "globex", roles: ["ORG_ADMIN"] },
      });
    });
    await rowOf("Synced sources", "theirs");
    const theirs = orgCalls("synced").filter(([b]) => b.org === "globex");
    expect(theirs.map(([b]) => b)).toEqual([{ org: "globex", rows: "synced", page_size: 50 }]);
    expect(screen.queryByRole("navigation", { name: "Pages of synced sources" })).toBeNull();
  });

  // Fails when a refresh blanks shown rows, or a failed one replaces them with the error.
  it("keeps the rows through a failed refresh, with a line Retry or the next good read removes", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    let fail = false;
    answer(() => {
      if (fail) throw new ApiError({ status: 503, code: "", message: "unavailable", requestId: "req-42" });
      return page({ sources: [synced({ name: "handbook" })] });
    });
    render(<HealthSources />);
    await rowOf("Synced sources", "handbook");
    fail = true;
    await tick();
    const line = await screen.findByText(/couldn't refresh the sources/);
    expect(line.closest("[role=status]")).toHaveTextContent("Request id req-42.");
    expect(screen.getByRole("table", { name: "Synced sources" })).toHaveTextContent("handbook");
    expect(screen.queryByRole("alert")).toBeNull();
    const before = orgCalls("synced").length;
    fail = false;
    fireEvent.click(within(line.closest("[role=status]") as HTMLElement).getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(screen.queryByText(/couldn't refresh the sources/)).toBeNull());
    expect(orgCalls("synced")).toHaveLength(before + 1);
    expect(orgCalls("synced").at(-1)?.[0]).toEqual({ org: "acme", rows: "synced", page_size: 50 });
  });

  // Fails when a refresh answered by a replica without the op replaces the tables for good.
  it("reads a missing op on a refresh as a failed refresh, which the next good read clears", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    let name = "handbook";
    let absent = false;
    answer(() => {
      if (absent) throw new ApiError({ status: 404, code: "UNKNOWN_OP", message: "" });
      return page({ sources: [synced({ name })] });
    });
    render(<HealthSources />);
    await rowOf("Synced sources", "handbook");
    absent = true;
    await tick();
    await screen.findByText(/couldn't refresh the sources/);
    expect(screen.getByRole("table", { name: "Synced sources" })).toHaveTextContent("handbook");
    expect(screen.queryByText("This server does not serve the org-wide source list yet.")).toBeNull();
    absent = false;
    name = "faq";
    await tick();
    await rowOf("Synced sources", "faq");
    expect(screen.queryByText(/couldn't refresh the sources/)).toBeNull();
  });

  // The breaker opens between two polls: the row says so, with why and since when.
  it("shows a breaker that opened within one refresh, with its likeliest reason and time", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const opened = ago(60_000);
    let open = false;
    answer(
      () => page(),
      () =>
        page({
          live: [
            open
              ? live({
                  breaker: "open",
                  opened_at: opened,
                  outcomes_24h: { "unavailable:upstream_error": 3, "unavailable:breaker_open": 2 },
                })
              : live(),
          ],
        }),
    );
    render(<HealthSources />);
    expect(cells(await rowOf("Live sources", "warehouse"))[3]).toBe("Closed");
    open = true;
    await tick();
    const { container } = render(<ListTime time={opened} quiet />);
    await waitFor(async () =>
      expect(cells(await rowOf("Live sources", "warehouse"))[3]).toBe(
        `Open: ${outcomeWord("unavailable:upstream_error")} · since ${container.textContent}`,
      ),
    );
    expect(screen.getAllByText(/live legs at once/)).toHaveLength(1);
  });

  it("shows a failed first read's error with its request id, keeps the other table, and retries that page", async () => {
    let fail = true;
    answer(() => {
      if (fail) throw new ApiError({ status: 503, code: "", message: "unavailable", requestId: "req-7" });
      return page({ sources: [synced({ name: "handbook" })] });
    });
    render(<HealthSources />);
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("Couldn't load sources");
    expect(alert).toHaveTextContent("req-7");
    await rowOf("Live sources", "warehouse");
    fail = false;
    await userEvent.click(within(alert).getByRole("button", { name: "Retry" }));
    await rowOf("Synced sources", "handbook");
    expect(orgCalls("synced").at(-1)?.[0]).toEqual({ org: "acme", rows: "synced", page_size: 50 });
  });

  it("reads empty pages as their empty lines, and a live_unread note as the warning in their place", async () => {
    answer(
      () => page(),
      () => page(),
    );
    render(<HealthSources />);
    expect(await screen.findByText("No document sources in this org.")).toBeInTheDocument();
    expect(
      await screen.findByText("No live source ran in the last 24 hours or changed its breaker in the last 7 days."),
    ).toBeInTheDocument();
    cleanup();
    answer(
      () => page({ degraded: ["knowledge.source.list_org: rate_unread (TimeoutError)"] }),
      () => page({ degraded: ["knowledge.source.list_org: live_unread (TimeoutError)"] }),
    );
    render(<HealthSources />);
    expect(
      await screen.findByText("Live sources could not be read; this table may be missing rows."),
    ).toBeInTheDocument();
    expect(screen.getByText("Upstream rates could not be read; the Rate column shows none.")).toBeInTheDocument();
    expect(screen.queryByText(/No live source ran/)).toBeNull();
  });

  it("says a server without the op does not serve the list", async () => {
    vi.mocked(listOrgSources).mockRejectedValue(new ApiError({ status: 404, code: "UNKNOWN_OP", message: "" }));
    render(<HealthSources />);
    expect(await screen.findByText("This server does not serve the org-wide source list yet.")).toBeInTheDocument();
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("falls back to the namespaces it administers when the server refuses the org-wide list", async () => {
    useStore.setState({ myNamespaces: [grant("team-a")] });
    vi.mocked(listOrgSources).mockRejectedValue(new ApiError({ status: 403, code: "AUTH_INSUFFICIENT", message: "" }));
    vi.mocked(listKnowledgeSources).mockResolvedValue({ sources: [entry("handbook", {})], enabled: true });
    vi.mocked(listLiveSources).mockResolvedValue({ sources: [] });
    render(<HealthSources />);
    await rowOf("Synced sources", "handbook");
    expect(vi.mocked(listKnowledgeSources).mock.calls[0][0]).toEqual({ org: "acme", namespace: "team-a" });
    // The namespace's own list holds every live source registered in it, so no window is named.
    expect(await screen.findByText("No live sources in the namespaces you administer.")).toBeInTheDocument();
    expect(screen.queryByText(/in the last 24 hours/)).toBeNull();
  });
});

describe("HealthSources for a namespace admin", () => {
  it("lists the active namespaces the caller administers, sorted", () => {
    const whoami = { authenticated: true as const, subject: "n@example.com", org: "acme", roles: ["USER"] };
    const mine = [grant("zeta"), grant("alpha"), { ...grant("pending"), status: "pending" as const }];
    mine.push({ ...grant("viewed"), role: "viewer" });
    expect(administered(whoami, mine)).toEqual(["alpha", "zeta"]);
    expect(administered(whoami, null)).toEqual([]);
  });

  // Fails when the poll reads every namespace Show more loaded, or none past the first page.
  it("reads five namespaces at a time, and each refresh only the first five", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const names = Array.from({ length: 12 }, (_, i) => `ns-${String(i).padStart(2, "0")}`);
    asNamespaceAdmin(names);
    vi.mocked(listKnowledgeSources).mockImplementation(async (id) => ({
      sources: [entry(`${id.namespace}-docs`, {})],
      enabled: true,
    }));
    vi.mocked(listLiveSources).mockResolvedValue({ sources: [] });
    const calls = () =>
      vi.mocked(listKnowledgeSources).mock.calls.length + vi.mocked(listLiveSources).mock.calls.length;
    render(<HealthSources />);
    await rowOf("Synced sources", "ns-04-docs");
    expect(calls()).toBe(2 * NS_PAGE);
    expect(listOrgSources).not.toHaveBeenCalled();
    expect(screen.queryByText("ns-05-docs")).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Show more" }));
    await rowOf("Synced sources", "ns-09-docs");
    expect(calls()).toBe(4 * NS_PAGE);
    expect(
      screen.getByText("Rows after the first 5 namespaces refresh when you open this tab again."),
    ).toBeInTheDocument();
    for (const n of [1, 2]) {
      await tick();
      await waitFor(() => expect(calls()).toBe((4 + 2 * n) * NS_PAGE));
      const read = vi
        .mocked(listKnowledgeSources)
        .mock.calls.slice(-NS_PAGE)
        .map(([id]) => id.namespace);
      expect(read).toEqual(names.slice(0, NS_PAGE));
    }
  });

  // Fails when Show more blanks the rows already read, or a namespace that appears before
  // the ones read is left unread.
  it("keeps the rows read while more namespaces load, and reads a namespace as soon as it appears", async () => {
    const names = Array.from({ length: 7 }, (_, i) => `ns-${i + 1}`);
    asNamespaceAdmin(names);
    const held: Record<string, () => void> = {};
    vi.mocked(listKnowledgeSources).mockImplementation(
      (id) =>
        new Promise((resolve) => {
          const answered = () => resolve({ sources: [entry(`${id.namespace}-docs`, {})], enabled: true });
          if (id.namespace === "ns-6" || id.namespace === "ns-7") held[id.namespace] = answered;
          else answered();
        }),
    );
    vi.mocked(listLiveSources).mockResolvedValue({ sources: [] });
    render(<HealthSources />);
    await rowOf("Synced sources", "ns-1-docs");
    await userEvent.click(screen.getByRole("button", { name: "Show more" }));
    await waitFor(() => expect(Object.keys(held)).toEqual(["ns-6", "ns-7"]));
    expect(screen.getByRole("table", { name: "Synced sources" })).toHaveTextContent("ns-5-docs");
    expect(screen.getByText("Reading the sources of 2 more namespaces…")).toBeInTheDocument();
    act(() => {
      held["ns-6"]();
      held["ns-7"]();
    });
    await rowOf("Synced sources", "ns-7-docs");
    expect(screen.queryByText(/Reading the sources of/)).toBeNull();

    // A namespace granted now sorts first: it is read at once, not at the next refresh.
    act(() => {
      useStore.setState({ myNamespaces: [grant("aa-new"), ...names.map(grant)] });
    });
    await rowOf("Synced sources", "aa-new-docs");
    const read = vi.mocked(listKnowledgeSources).mock.calls.map(([id]) => id.namespace);
    expect(read.filter((ns) => ns === "aa-new")).toEqual(["aa-new"]);
    expect(read.filter((ns) => ns === "ns-5")).toEqual(["ns-5"]);
  });

  // Fails when a cell reads a field the namespace's lists do not serve, or drops one they do.
  it("maps each entry's error, last sync and rate, and reads state, bound, breaker and outcomes as a dash", async () => {
    asNamespaceAdmin(["team-a"]);
    const last = ago(2 * 3600_000);
    vi.mocked(listKnowledgeSources).mockResolvedValue({
      sources: [
        entry("failing", { error: "http_403", last_synced_at: last }, rate({ declared_rps: 5 })),
        entry("unsynced", {}),
      ],
      enabled: true,
    });
    vi.mocked(listLiveSources).mockResolvedValue({ sources: [{ name: "warehouse", engine: "clickhouse" }] });
    render(<HealthSources />);
    const failing = cells(await rowOf("Synced sources", "failing"));
    expect(failing[3]).toBe("—http_403");
    expect(failing[4]).toContain(listTime(last));
    expect(failing[5]).toBe("—");
    expect(failing[6]).toBe("5 req/s");
    expect(cells(await rowOf("Synced sources", "unsynced")).slice(3)).toEqual(["—", "never", "—", "—"]);
    expect(cells(await rowOf("Live sources", "warehouse"))).toEqual(["team-a", "warehouse", "clickhouse", "—", "—"]);
    expect(screen.queryByText(/live legs at once/)).toBeNull();
  });

  // Fails when the namespace path shows a remedy status's raw error in place of its badge.
  it("words a namespace entry's remedy status as its badge and tip", async () => {
    asNamespaceAdmin(["team-a"]);
    const action = "Ask an admin of the upstream account to turn the API back on.";
    vi.mocked(listKnowledgeSources).mockResolvedValue({
      sources: [
        entry("off", {
          status: "upstream_disabled",
          error: "the upstream API is turned off (accessnotconfigured)",
          disabled: { reason: "accessnotconfigured", action, at: ago(60_000) },
        }),
        entry("budget", { status: "upstream_budget_unavailable", error: "upstream_budget_unavailable" }),
        entry("failing", { status: "failed", error: "http_500" }),
      ],
      enabled: true,
    });
    vi.mocked(listLiveSources).mockResolvedValue({ sources: [] });
    render(<HealthSources />);
    expect(cells(await rowOf("Synced sources", "off"))[3]).toBe(`—Upstream API turned off${action}`);
    const budget = cells(await rowOf("Synced sources", "budget"))[3];
    expect(budget).toContain("Waiting to sync");
    expect(budget).not.toContain("upstream_budget_unavailable");
    expect(cells(await rowOf("Synced sources", "failing"))[3]).toBe("—http_500");
  });

  // Fails when a namespace past the live list's page drops its other sources without a word.
  it("names a namespace whose live list answered a full page", async () => {
    asNamespaceAdmin(["team-a", "team-b"]);
    vi.mocked(listKnowledgeSources).mockResolvedValue({ sources: [], enabled: true });
    vi.mocked(listLiveSources).mockImplementation(async (id) => ({
      sources: Array.from({ length: id.namespace === "team-b" ? LIVE_SOURCES_MAX : 1 }, (_, i) => ({
        name: `${id.namespace}-${i}`,
        engine: "clickhouse",
      })),
    }));
    render(<HealthSources />);
    await rowOf("Live sources", "team-b-999");
    expect(
      screen.getByText(`Only the first ${LIVE_SOURCES_MAX} live sources of team-b are shown.`),
    ).toBeInTheDocument();
  });

  it("hides the live table with a line where the server does not list live sources", async () => {
    asNamespaceAdmin(["team-a"]);
    vi.mocked(listKnowledgeSources).mockResolvedValue({ sources: [entry("handbook", {})], enabled: true });
    vi.mocked(listLiveSources).mockRejectedValue(new ApiError({ status: 404, code: "UNKNOWN_OP", message: "" }));
    render(<HealthSources />);
    await rowOf("Synced sources", "handbook");
    expect(await screen.findByText("This server does not list live sources yet.")).toBeInTheDocument();
    expect(screen.queryByRole("table", { name: "Live sources" })).toBeNull();
  });

  it("names the namespaces whose read failed and keeps the others' rows", async () => {
    asNamespaceAdmin(["team-a", "team-b"]);
    vi.mocked(listKnowledgeSources).mockImplementation(async (id) => {
      if (id.namespace === "team-b") throw new ApiError({ status: 503, code: "", message: "", requestId: "req-9" });
      return { sources: [entry("handbook", {})], enabled: true };
    });
    vi.mocked(listLiveSources).mockResolvedValue({ sources: [] });
    render(<HealthSources />);
    await rowOf("Synced sources", "handbook");
    // team-b shows no rows, so the line names no read time.
    const line = (await screen.findByText(/^Couldn't read the sources of team-b/)).closest("[role=status]");
    expect(line).toHaveTextContent("Request id req-9.");
    expect(line).not.toHaveTextContent("Showing the read from");
    expect(screen.queryByRole("alert")).toBeNull();
  });

  // Fails when the line dates a failed namespace's rows by a newer read of another one.
  it("dates the rows a failed namespace still shows by that namespace's own read", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    asNamespaceAdmin(["team-a", "team-b"]);
    let readsOfB = 0;
    vi.mocked(listKnowledgeSources).mockImplementation(async (id) => {
      if (id.namespace === "team-b" && ++readsOfB > 1) throw new ApiError({ status: 503, code: "", message: "" });
      return { sources: [entry(`${id.namespace}-docs`, {})], enabled: true };
    });
    vi.mocked(listLiveSources).mockResolvedValue({ sources: [] });
    render(<HealthSources />);
    await rowOf("Synced sources", "team-b-docs");
    const firstRead = Date.now();
    await tick();
    const line = (await screen.findByText(/couldn't read the sources of team-b/)).closest("[role=status]");
    const shown = line?.querySelector("time")?.getAttribute("dateTime") ?? "";
    expect(Date.parse(shown)).toBeLessThanOrEqual(firstRead);
    expect(screen.getByText("team-b-docs")).toBeInTheDocument();
  });

  // Fails when a namespace's older read, answering last, overwrites its newer answer.
  it("keeps a namespace's latest answer when an older read of it fails later", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    asNamespaceAdmin(["team-a", "team-b"]);
    const down = () => new ApiError({ status: 503, code: "", message: "" });
    let late: (e: unknown) => void = () => {};
    let reads = 0;
    vi.mocked(listKnowledgeSources).mockImplementation((id) => {
      if (id.namespace === "team-a") return Promise.resolve({ sources: [entry("handbook", {})], enabled: true });
      reads += 1;
      if (reads === 1) return Promise.reject(down());
      // The poll's read of team-b, answered after Retry's.
      if (reads === 2) return new Promise((_, reject) => (late = reject));
      return Promise.resolve({ sources: [entry("faq", {})], enabled: true });
    });
    vi.mocked(listLiveSources).mockResolvedValue({ sources: [] });
    render(<HealthSources />);
    await screen.findByText(/^Couldn't read the sources of team-b/);
    await tick();
    await waitFor(() => expect(reads).toBe(2));
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    await rowOf("Synced sources", "faq");
    await act(async () => late(down()));
    await rowOf("Synced sources", "handbook");
    expect(screen.queryByText(/couldn't read the sources/i)).toBeNull();
    expect(screen.getByText("faq")).toBeInTheDocument();
  });
});

describe("Retry failed on a source row", () => {
  const counts = { item: 3, dependency: 12, queued: 0 };
  const menu = (name: string) => screen.findByRole("button", { name: `Retry failed items of ${name}` });

  // Fails when the menu offers a class with no failed items, or when it shows on a row
  // whose namespace the caller does not administer.
  it("offers one entry per class with failures, on the org path, to an admin of the row's namespace", async () => {
    asOrgAdmin();
    answer(() =>
      page({
        sources: [
          synced({ name: "handbook", failed_counts: counts }),
          synced({ name: "wiki", failed_counts: { item: 0, dependency: 4, queued: 0 } }),
          synced({ name: "other", failed_counts: counts, can_retry: false }),
          synced({ name: "clean", failed_counts: { item: 0, dependency: 0, queued: 5 } }),
          // An answer from a server a release behind carries no counts.
          synced({ name: "older" }),
        ],
      }),
    );
    render(<HealthSources />);
    await userEvent.click(await menu("handbook"));
    expect((await screen.findAllByRole("menuitem")).map((m) => m.textContent)).toEqual([
      "Dependency failures (12)",
      "Item failures (3)",
    ]);
    await userEvent.keyboard("{Escape}");
    await userEvent.click(await menu("wiki"));
    expect((await screen.findAllByRole("menuitem")).map((m) => m.textContent)).toEqual(["Dependency failures (4)"]);
    expect(screen.queryByRole("button", { name: "Retry failed items of other" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Retry failed items of clean" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Retry failed items of older" })).toBeNull();
  });

  // Fails when the request sends `full`, names another class, or the toast miscounts.
  it("re-queues the chosen class with sync_now retry and says how many items", async () => {
    asOrgAdmin();
    answer(() => page({ sources: [synced({ name: "handbook", failed_counts: counts })] }));
    vi.mocked(syncKnowledgeSourceNow).mockResolvedValue({
      name: "handbook",
      enabled: true,
      requeued: { dependency: 12 },
    });
    render(<HealthSources />);
    await userEvent.click(await menu("handbook"));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Dependency failures (12)" }));
    await waitFor(() =>
      expect(syncKnowledgeSourceNow).toHaveBeenCalledWith(
        { org: "acme", namespace: "team-a" },
        "handbook",
        false,
        false,
        ["dependency"],
      ),
    );
    expect(toast).toHaveBeenCalledWith("12 items will be tried again in the next full sync of handbook");
  });

  it("says 1 item for one, and names a server that did not read retry", async () => {
    asOrgAdmin();
    answer(() =>
      page({ sources: [synced({ name: "handbook", failed_counts: { item: 1, dependency: 0, queued: 0 } })] }),
    );
    vi.mocked(syncKnowledgeSourceNow).mockResolvedValueOnce({ name: "handbook", enabled: true, requeued: { item: 1 } });
    render(<HealthSources />);
    await userEvent.click(await menu("handbook"));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Item failures (1)" }));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith("1 item will be tried again in the next full sync of handbook"),
    );
    vi.mocked(syncKnowledgeSourceNow).mockResolvedValueOnce({
      name: "handbook",
      enabled: true,
      ignored_args: ["retry"],
    });
    await userEvent.click(await menu("handbook"));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Item failures (1)" }));
    await waitFor(() =>
      expect(toast).toHaveBeenLastCalledWith(
        "This server does not retry by failure class yet; a plain sync of handbook was requested.",
        "info",
      ),
    );
  });

  // Fails when a second click can send while the first call runs, or a refusal is silent.
  it("disables the menu while the call runs and toasts a refusal", async () => {
    asOrgAdmin();
    answer(() => page({ sources: [synced({ name: "handbook", failed_counts: counts })] }));
    let refuse: (e: unknown) => void = () => {};
    vi.mocked(syncKnowledgeSourceNow).mockImplementation(
      () =>
        new Promise((_, reject) => {
          refuse = reject;
        }),
    );
    render(<HealthSources />);
    await userEvent.click(await menu("handbook"));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Item failures (3)" }));
    expect(await menu("handbook")).toBeDisabled();
    expect((await menu("handbook")).textContent).toBe("Retrying…");
    const err = new ApiError({ status: 403, code: "FORBIDDEN", message: "no" });
    await act(async () => refuse(err));
    await waitFor(() => expect(toastError).toHaveBeenCalledWith("Couldn't retry the failed items of handbook", err));
    expect(await menu("handbook")).toBeEnabled();
  });

  // Fails when the namespace path drops `sync.failed_counts` or reads another namespace.
  it("reads the counts from sync.failed_counts on the namespace path", async () => {
    asNamespaceAdmin(["team-b"]);
    vi.mocked(listKnowledgeSources).mockResolvedValue({
      sources: [entry("handbook", { failed_counts: counts })],
      enabled: true,
    });
    vi.mocked(listLiveSources).mockResolvedValue({ sources: [] });
    vi.mocked(syncKnowledgeSourceNow).mockResolvedValue({ name: "handbook", enabled: true, requeued: { item: 3 } });
    render(<HealthSources />);
    await userEvent.click(await menu("handbook"));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Item failures (3)" }));
    await waitFor(() =>
      expect(syncKnowledgeSourceNow).toHaveBeenCalledWith(
        { org: "acme", namespace: "team-b" },
        "handbook",
        false,
        false,
        ["item"],
      ),
    );
  });
});
