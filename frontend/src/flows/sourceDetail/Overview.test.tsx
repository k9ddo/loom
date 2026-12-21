// A source's Overview opens on its card for every reader of the place: the description,
// tags, authority grade and archive from the details' card, and the four clocks and the
// tier from one catalogue read of the source, the details' only clocks. The read asks for
// the clocks and the mode alone; a server without the card or the catalogue shows none of
// their lines, and a failed read says so with its request id. Edit card… is the place's
// administrator's.
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { KnowledgeCatalogOutput } from "../../api/catalog";
import fixture from "../../api/catalog.fixture.json";
import type { KnowledgeSourceDetail } from "../../lib/knowledgeSources";
import { axeViolations } from "../../test/axe";
import { useStore } from "../../lib/state";
import { renderAsRoles, ROLE_NAMESPACE } from "../../test/renderAsRoles";
import { cleanup, render, screen } from "../../test/rtl";
import { CLOCKS_UNREAD } from "./CardBlock";
import { Overview } from "./Overview";
import { detailView } from "./view";

const ADMIN_PAGE: KnowledgeCatalogOutput = fixture.admin;
const CARD = {
  description: "Holds the team's runbooks since 2024; dates are edit dates.",
  tags: ["team:platform"],
  authority: "authoritative",
  lifecycle: { status: "archived", archived_on: "2026-01-31", preferred: ["team/handbook"] },
};
const DETAIL: KnowledgeSourceDetail = {
  name: "runbooks",
  kind: "gdrive",
  credential_mode: "shared",
  access: "namespace",
  config: { folder_ids: ["abc"] },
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
  card: CARD,
};
// The source's card as the catalogue answers it: every clock, the tier `rolling`.
const CLOCKS = {
  ...ADMIN_PAGE.sources[0],
  clocks: {
    content: { at: "2026-12-01T09:30:00Z", bound_s: 900, state: "current" },
    permissions: { at: null, bound_s: 3600, state: "behind" },
    discoverability: { at: null, bound_s: 0, state: "not_applicable" },
    deletion: { at: "2026-12-01T09:30:00Z", bound_s: 259200, state: "withheld" },
  },
};

let answer: () => Response;
const fetchMock = vi.fn(async (path: string, _init: { body: string }) => {
  if (path !== "/v1/knowledge.catalog") throw new Error(`unexpected call: ${path}`);
  return answer();
});
const sent = () =>
  fetchMock.mock.calls.map(([, init]) => {
    const { consumer: _label, ...body } = JSON.parse(init.body) as Record<string, unknown>;
    return body;
  });

function overview(detail: KnowledgeSourceDetail = DETAIL, onEditCard?: () => void) {
  return (
    <main>
      <Overview
        org="acme"
        namespace={ROLE_NAMESPACE}
        detail={detail}
        view={detailView(detail, "namespace")}
        onEditCard={onEditCard}
      />
    </main>
  );
}

beforeEach(() => {
  vi.stubGlobal("fetch", fetchMock);
  answer = () => Response.json({ ...ADMIN_PAGE, sources: [CLOCKS] });
});

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
  vi.unstubAllGlobals();
});

describe("the Overview's card", () => {
  // Fails when a reader misses a part of the card, a clock shows without its state, time or
  // bound, the clocks show twice, Edit card… shows to anyone but the place's administrator,
  // or the read asks for more than the clocks and the mode.
  it("shows every reader the card, its clocks and tier, and an admin Edit card…", async () => {
    await renderAsRoles(
      // The details hand Edit card… to the place's administrator (`caller.admin`).
      () => overview(DETAIL, useStore.getState().myNamespaces?.[0]?.role === "admin" ? vi.fn() : undefined),
      ["viewer", "admin"],
      async (role, view) => {
        const edit = view.queryByRole("button", { name: "Edit card…" });
        expect(!!edit, role).toBe(role === "admin");
        expect(await view.findByText(/^Content:/, {}, { timeout: 5000 }), role).toBeInTheDocument();
        expect(view.getByText(CARD.description)).toBeInTheDocument();
        expect(view.getByText("team:platform")).toBeInTheDocument();
        expect(view.getByText("Authoritative")).toBeInTheDocument();
        expect(view.getByText("Recent copies")).toBeInTheDocument();
        expect(view.getByText("2026-01-31. Use team/handbook.")).toBeInTheDocument();
        const content = view.getByText(/^Content:/);
        expect(content).toHaveTextContent(/^Content: Current · at .+ · within 15m 0s$/);
        expect(view.getAllByText(/^Content:/)).toHaveLength(1);
        expect(view.getByText(/^Permissions:/)).toHaveTextContent("Permissions: Behind · at — · within 60m 0s");
        expect(view.getByText(/^Discoverability:/)).toHaveTextContent(/^Discoverability: Does not apply$/);
        expect(view.getByText(/^Deletion:/)).toHaveTextContent("Deletion: Withheld");
      },
    );
    expect(sent()).toEqual(
      Array(2).fill({
        org: "acme",
        namespace: ROLE_NAMESPACE,
        sources: ["runbooks"],
        fields: ["clocks", "mode"],
        include_items: false,
      }),
    );
  });

  // Fails when Edit card… shows without the administrator's handler, or does not call it.
  it("offers Edit card… to the place's administrator alone", async () => {
    const onEditCard = vi.fn();
    const user = userEvent.setup();
    const { baseElement, unmount } = render(overview(DETAIL, onEditCard));
    await screen.findByText(/^Content:/, {}, { timeout: 5000 });
    expect(await axeViolations(baseElement)).toEqual([]);
    await user.click(screen.getByRole("button", { name: "Edit card…" }));
    expect(onEditCard).toHaveBeenCalledTimes(1);
    unmount();
    render(overview(DETAIL));
    await screen.findByText(/^Content:/, {}, { timeout: 5000 });
    expect(screen.queryByRole("button", { name: "Edit card…" })).toBeNull();
  });

  // Fails when a server a release behind (no card, no catalogue) leaves a line of the card,
  // or the rest of the Overview is lost.
  it("shows no card line from a server without the card or the catalogue", async () => {
    answer = () => Response.json({ detail: { code: "UNKNOWN_OP" } }, { status: 404 });
    render(overview({ ...DETAIL, card: undefined }));
    await vi.waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(1));
    expect(await screen.findByText("Documents")).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Card" })).toBeNull();
    expect(screen.queryByText(/^Content:/)).toBeNull();
    expect(screen.queryByText(CLOCKS_UNREAD)).toBeNull();
  });

  // Fails when a failed read hides its request id, or takes the card's other lines with it.
  it("says the clocks could not be read, with the request id", async () => {
    answer = () => Response.json({ detail: "boom" }, { status: 500, headers: { "X-Request-Id": "req-123" } });
    render(overview());
    expect(await screen.findByText(CLOCKS_UNREAD, {}, { timeout: 5000 })).toBeInTheDocument();
    expect(screen.getByText("request id req-123")).toBeInTheDocument();
    expect(screen.getByText(CARD.description)).toBeInTheDocument();
  });
});
