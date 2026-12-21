import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { axeViolations } from "../test/axe";
import { renderAsRoles } from "../test/renderAsRoles";
import { cleanup, render, screen } from "../test/rtl";

vi.mock("../api/catalog", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/catalog")>()),
  readCatalog: vi.fn(),
}));
import { readCatalog } from "../api/catalog";
import { ApiError } from "../lib/errors";
import { CATALOGUE_EMPTY_TITLE } from "./Catalogue";
import { LIVE_EMPTY, SourcesTabs } from "./SourcesTabs";

const LIST = <p>The namespace's sources</p>;
const tabNames = () => screen.getAllByRole("tab").map((t) => t.textContent);
const EMPTY_PAGE = { sources: [], repository_sets: [], pushed_sets: [], summary: [], next: null, ignored_args: [] };
const tabs = (admin = false) => <SourcesTabs list={LIST} org="acme" namespace="team" admin={admin} />;

// In braces: a hook that returns a function has it called as its teardown.
beforeEach(() => {
  vi.mocked(readCatalog).mockResolvedValue({ pages: [EMPTY_PAGE], cut: false });
});

afterEach(() => {
  cleanup();
  vi.resetAllMocks();
  vi.unstubAllGlobals();
  history.replaceState(null, "", "/");
});

describe("the Sources panel's tabs", () => {
  // Fails when a role is not shown a tab, the Catalogue tab among them for a viewer.
  it("every role sees Sources, Catalogue and Live, on Sources", async () => {
    history.replaceState(null, "", "/library?sources=open");
    await renderAsRoles(
      () => tabs(),
      ["viewer", "writer", "admin"],
      (role, view) => {
        expect(tabNames(), role).toEqual(["Sources", "Catalogue", "Live"]);
        expect(view.getByRole("tablist", { name: "Document sources" })).toBeInTheDocument();
        expect(view.getByRole("tab", { name: "Sources" })).toHaveAttribute("aria-selected", "true");
        expect(view.getByText("The namespace's sources")).toBeInTheDocument();
      },
    );
    expect(readCatalog).not.toHaveBeenCalled();
  });

  // Fails when the address does not open its tab, or a value this build does not know
  // opens anything but Sources.
  it.each([
    ["catalogue", "Catalogue", CATALOGUE_EMPTY_TITLE],
    ["live", "Live", LIVE_EMPTY],
    ["cards", "Sources", "The namespace's sources"],
  ])("opens the tab the address names: %s", async (value, tab, text) => {
    history.replaceState(null, "", `/library?sources=open&sources_tab=${value}`);
    // In a landmark, as the Library draws it.
    const { baseElement } = render(<main>{tabs()}</main>);
    expect(screen.getByRole("tab", { name: tab })).toHaveAttribute("aria-selected", "true");
    expect(await screen.findByText(text)).toBeInTheDocument();
    expect(await axeViolations(baseElement)).toEqual([]);
  });

  // Fails when a tab is not written to the address, Sources leaves a key behind, the
  // Library's load reads the catalogue, or a switch back to the Catalogue does not read it
  // again.
  it("writes the open tab to the address and reads the catalogue only while it shows", async () => {
    const fetched = vi.fn();
    vi.stubGlobal("fetch", fetched);
    history.replaceState(null, "", "/library?namespace=team&sources=open");
    const user = userEvent.setup();
    render(tabs(true));
    expect(readCatalog).not.toHaveBeenCalled();
    await user.click(screen.getByRole("tab", { name: "Catalogue" }));
    expect(window.location.search).toBe("?namespace=team&sources=open&sources_tab=catalogue");
    expect(await screen.findByText(CATALOGUE_EMPTY_TITLE)).toBeInTheDocument();
    expect(readCatalog).toHaveBeenCalledTimes(1);
    expect(vi.mocked(readCatalog).mock.calls[0][1]).toMatchObject({ lint: true });
    // The arrow keys move between tabs and open each.
    await user.keyboard("{ArrowRight}");
    expect(screen.getByRole("tab", { name: "Live" })).toHaveFocus();
    expect(screen.getByText(LIVE_EMPTY)).toBeInTheDocument();
    expect(window.location.search).toBe("?namespace=team&sources=open&sources_tab=live");
    await user.click(screen.getByRole("tab", { name: "Catalogue" }));
    expect(await screen.findByText(CATALOGUE_EMPTY_TITLE)).toBeInTheDocument();
    expect(readCatalog).toHaveBeenCalledTimes(2);
    await user.click(screen.getByRole("tab", { name: "Sources" }));
    expect(window.location.search).toBe("?namespace=team&sources=open");
    expect(screen.getByText("The namespace's sources")).toBeInTheDocument();
    expect(fetched).not.toHaveBeenCalled();
  });

  // Fails when a server without the catalogue leaves its tab, or leaves the panel on it.
  it("drops the Catalogue tab when the server does not serve the catalogue", async () => {
    vi.mocked(readCatalog).mockRejectedValue(new ApiError({ status: 404, code: "UNKNOWN_OP" }));
    history.replaceState(null, "", "/library?sources=open&sources_tab=catalogue");
    render(tabs());
    expect(await screen.findByText("The namespace's sources")).toBeInTheDocument();
    expect(tabNames()).toEqual(["Sources", "Live"]);
    expect(screen.getByRole("tab", { name: "Sources" })).toHaveAttribute("aria-selected", "true");
    expect(window.location.search).toBe("?sources=open");
  });
});
