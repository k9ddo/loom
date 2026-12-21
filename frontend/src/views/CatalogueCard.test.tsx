// One catalogue card as the server answered it: its headline in words, its items (the
// first ten, Show all, a mirrored item by name), the summary line that names it, its probe
// for an admin and a viewer, the withheld description, and the admin block's spend and
// rate, which show only when the answer carries them.
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { CatalogCard, CatalogItem, KnowledgeCatalogOutput } from "../api/catalog";
import fixture from "../api/catalog.fixture.json";
import { CLOCK_WORDS, MIRRORED_SPEND_NOTE, TIER_WORDS } from "../lib/catalogCard";
import { rateWords } from "../lib/knowledgeSources";
import { act, cleanup, render, screen, within } from "../test/rtl";
import { CatalogueCard, DESCRIPTION_WITHHELD } from "./CatalogueCard";

const ADMIN: KnowledgeCatalogOutput = fixture.admin;
const VIEWER: KnowledgeCatalogOutput = fixture.viewer;
const [RUNBOOKS, PRIVATE] = ADMIN.sources;
const item = (n: number): CatalogItem => ({ ...RUNBOOKS.items[0], key: `channel:C${n}`, name: `channel-${n}` });
const probe = (...outcomes: string[]) => ({
  ran_at: "2026-12-01T09:30:00Z",
  failing: outcomes.includes("no_hit"),
  examples: outcomes.map((outcome, example) => ({ example, outcome, reason: "" })),
});

function show(card: CatalogCard, summary: string[] = [], onEdit?: () => void) {
  render(<CatalogueCard card={card} summary={summary} onEdit={onEdit} />);
  return screen.getByRole("region", { name: card.name });
}

afterEach(() => cleanup());

describe("CatalogueCard", () => {
  // Fails when kind and type are joined as a tag, the mode or state reads as a code, or
  // the tier and a clock show no words.
  it("shows the headline in words", () => {
    const card = show(RUNBOOKS);
    expect(within(card).getByText("source")).toBeInTheDocument();
    expect(card).not.toHaveTextContent("source:web");
    expect(within(card).getByText("rolling (28 days)")).toBeInTheDocument();
    expect(within(card).getByText("Recent copies")).toBeInTheDocument();
    expect(within(card).getByText("Authoritative")).toBeInTheDocument();
    // The state's badge follows the name.
    expect(card.textContent).toMatch(/^runbooksCurrent/);
    expect(card).toHaveTextContent("Content: Current · at");
    expect(card).toHaveTextContent("within 15m 0s");
    expect(card).toHaveTextContent("Discoverability: Does not apply");
  });

  // Fails when a tier's or a clock's word is shown without what it means.
  it("titles the tier and each clock state", async () => {
    const card = show(PRIVATE);
    const tier = within(card).getByText(TIER_WORDS.indexed_mirrored.word);
    act(() => tier.focus());
    expect(await screen.findByRole("tooltip")).toHaveTextContent(TIER_WORDS.indexed_mirrored.title);
    cleanup();
    const again = show(PRIVATE);
    const withheld = within(again).getByText(CLOCK_WORDS.withheld.word);
    act(() => withheld.focus());
    expect(await screen.findByRole("tooltip")).toHaveTextContent(CLOCK_WORDS.withheld.title);
  });

  // Fails when a card lists more than ten items before Show all, counts a summary line in
  // Show all, or Show all does not list them all.
  it("lists ten items, then all of them on Show all", async () => {
    const card = show({ ...RUNBOOKS, items: Array.from({ length: 500 }, (_, n) => item(n)) });
    expect(within(card).getAllByText(/^channel-\d+$/)).toHaveLength(10);
    await userEvent.click(within(card).getByRole("button", { name: "Show all 500 items" }));
    expect(within(card).getAllByText(/^channel-\d+$/)).toHaveLength(500);
    expect(within(card).queryByRole("button", { name: /^Show all/ })).toBeNull();
  });

  // Fails when a follow-mode card's summary line is counted as items, shows under another
  // card, or is lost.
  it("shows its own summary line under the card and nothing more", () => {
    const follow = { ...RUNBOOKS, name: "follow", items: [item(1), item(2), item(3)] };
    const summary = ["eng/follow: follows 500 channels", "eng/follow2: follows 3 channels"];
    const card = show(follow, summary);
    expect(within(card).getAllByText(/^channel-\d+$/)).toHaveLength(3);
    expect(within(card).queryByRole("button", { name: /^Show all/ })).toBeNull();
    expect(within(card).getByText("follows 500 channels")).toBeInTheDocument();
    expect(within(card).queryByText("follows 3 channels")).toBeNull();
  });

  // Fails when a mirrored item an admin's lists do not admit shows a count, or its listing
  // state is lost.
  it("shows a name-only item by its name and listing alone", () => {
    const card = show(PRIVATE);
    const row = within(card).getByText("p", { exact: true }).closest("li") as HTMLElement;
    expect(row).toHaveTextContent("stale");
    expect(row).not.toHaveTextContent(/document/);
    expect(card).toHaveTextContent("incident-review waits for its notice (3h 0m)");
  });

  // Fails when an admin does not read each failing example and missing field, a viewer
  // reads more than the counts, or a passing probe shows a line.
  it("words the probe for an admin and a viewer", () => {
    const failing = { probe: probe("ok", "no_hit", "ok"), missing_fields: ["label"] };
    expect(show({ ...RUNBOOKS, ...failing })).toHaveTextContent(
      "Example 2 found nothing (no_hit); field label is no longer provided",
    );
    cleanup();
    expect(show({ ...VIEWER.sources[0], ...failing })).toHaveTextContent(
      "1 of 3 examples found nothing; 1 field no longer provided",
    );
    cleanup();
    expect(show({ ...RUNBOOKS, probe: probe("ok", "ok"), missing_fields: [] })).not.toHaveTextContent(/found nothing/);
  });

  // Fails when a description withheld by a refusing finding is said so to a viewer, or not
  // to an admin, who has the findings.
  it("says a withheld description to an admin alone", () => {
    const refusing = { rule: "agent_phrase", action: "refuse", field: "description", detail: "agents must" };
    expect(show({ ...RUNBOOKS, description: null, card_lint: [refusing] })).toHaveTextContent(DESCRIPTION_WITHHELD);
    cleanup();
    expect(show({ ...VIEWER.sources[0], description: null })).not.toHaveTextContent(DESCRIPTION_WITHHELD);
  });

  // Fails when the spend or rate shows without the answer carrying it, the rate reads in
  // other words than the Library row's, or the mirrored note is missing.
  it("shows the spend and rate the answer carries, and the mirrored note", () => {
    const card = show(RUNBOOKS);
    expect(card).toHaveTextContent("Last 30 days: $0.42 embedding, $0.10 extraction");
    expect(card).not.toHaveTextContent(MIRRORED_SPEND_NOTE);
    expect(card).toHaveTextContent(`Rate: ${rateWords(RUNBOOKS.rate).text}`);
    cleanup();
    expect(show(PRIVATE)).toHaveTextContent(MIRRORED_SPEND_NOTE);
    cleanup();
    const viewer = show(VIEWER.sources[0]);
    expect(viewer).not.toHaveTextContent(/Last 30 days|Rate:/);
    expect(within(viewer).queryByRole("list", { name: "Lint findings" })).toBeNull();
  });

  // Fails when Edit card… shows without `onEdit`, or does not call it.
  it("offers Edit card… only with onEdit", async () => {
    const onEdit = vi.fn();
    const card = show(RUNBOOKS, [], onEdit);
    await userEvent.click(within(card).getByRole("button", { name: "Edit card…" }));
    expect(onEdit).toHaveBeenCalledTimes(1);
    cleanup();
    expect(within(show(RUNBOOKS)).queryByRole("button", { name: "Edit card…" })).toBeNull();
  });
});
