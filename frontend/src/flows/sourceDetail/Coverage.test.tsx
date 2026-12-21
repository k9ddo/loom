import { describe, expect, it } from "vitest";
import type { KnowledgeSourceDetail, SourceCaller } from "../../lib/knowledgeSources";
import { axeViolations } from "../../test/axe";
import { render, screen, within } from "../../test/rtl";
import { Coverage } from "./Coverage";

const READER: SourceCaller = { subject: "rae", admin: false, writer: false, platformAdmin: false, closed: false };
const ADMIN: SourceCaller = { ...READER, subject: "ada", admin: true, writer: true };

const DETAIL: KnowledgeSourceDetail = {
  name: "tickets",
  kind: "gdrive",
  credential_mode: "shared",
  access: "namespace",
  config: {},
  created_by: "ada",
  created_at: "",
  sync: {
    requested_at: "",
    last_synced_at: "2026-03-01T12:30:00+00:00",
    status: "ok",
    documents_seen: 4,
    changed: 4,
    removed: 0,
    unconverted: 0,
    unconverted_reasons: {},
    skipped: 0,
    error: "",
    links_written: 3,
    links_retracted: 1,
    links_invalid: 1,
    links_capped: 4,
    links_refused: { self_link: 1, relation_unknown: 2 },
  },
  documents: [],
};

const CHANNELS = {
  busy: null,
  expired: false,
  headingId: "channels",
  rowRef: () => {},
  onReadAgain: () => {},
  onRemove: () => {},
};

function show(detail: KnowledgeSourceDetail, caller: SourceCaller, hidden = false) {
  return render(
    <Coverage
      org="acme"
      namespace="docs"
      detail={detail}
      caller={caller}
      hidden={hidden}
      channels={CHANNELS}
      onWaitingChanged={() => {}}
    />,
  );
}

const linksBlock = () => screen.queryByRole("heading", { name: /^Links, last pass/ })?.closest("section") ?? null;

describe("Coverage: links of the last pass", () => {
  // Fails when an administrator cannot read what the last pass did to the links, or a
  // refusal reason is only reachable on hover.
  it("an administrator sees the counts and one line per refusal reason", async () => {
    const { container } = show(DETAIL, ADMIN);
    const block = linksBlock();
    expect(block).not.toBeNull();
    const section = within(block as HTMLElement);
    expect(section.getByRole("heading", { name: /^Links, last pass \(.+\)$/ })).toBeInTheDocument();
    const terms = section.getAllByRole("term").map((t) => t.textContent);
    const values = section.getAllByRole("definition").map((d) => d.textContent);
    expect(Object.fromEntries(terms.map((t, i) => [t, values[i]]))).toEqual({
      Written: "3",
      Retracted: "1",
      Invalid: "1",
      Capped: "4",
      Refused: "3",
    });
    const reasons = section.getByRole("list", { name: "Links refused, by reason" });
    expect(
      within(reasons)
        .getAllByRole("listitem")
        .map((li) => li.textContent),
    ).toEqual(["relation_unknown 2", "self_link 1"]);
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails when a reader of the place is shown counts the dashboard keeps for its
  // administrators.
  it("a reader sees the progress line and no links block", () => {
    show(DETAIL, READER);
    expect(screen.getByText("Progress")).toBeInTheDocument();
    expect(linksBlock()).toBeNull();
  });

  // Fails when an answer without the counts (an older server's) renders an empty block,
  // or a source whose details are withheld shows one.
  it("an answer without the counts, or a withheld source, shows no block", () => {
    const older = { ...DETAIL.sync };
    for (const name of ["links_written", "links_retracted", "links_invalid", "links_capped", "links_refused"] as const)
      delete older[name];
    const first = show({ ...DETAIL, sync: older }, ADMIN);
    expect(linksBlock()).toBeNull();
    first.unmount();
    show(DETAIL, ADMIN, true);
    expect(linksBlock()).toBeNull();
  });

  // Fails when a source the server shows no counts of reads its default zeros as a pass
  // that wrote nothing: a mirrored, a worker or a connected source's sync carries them.
  it.each([
    ["mirrored", { access: "mirrored" }],
    ["worker", { kind: "mcp" }],
    ["connected", { credential_mode: "connected" }],
  ])("a %s source shows no block", (_name, over) => {
    const zeros = {
      ...DETAIL.sync,
      links_written: 0,
      links_retracted: 0,
      links_invalid: 0,
      links_capped: 0,
      links_refused: {},
    };
    show({ ...DETAIL, ...over, sync: zeros }, ADMIN);
    expect(screen.getByText("Progress")).toBeInTheDocument();
    expect(linksBlock()).toBeNull();
  });

  // Fails when a pass that refused nothing lists an empty reasons list.
  it("a pass with no refusal lists no reasons", () => {
    show({ ...DETAIL, sync: { ...DETAIL.sync, links_refused: {} } }, ADMIN);
    expect(within(linksBlock() as HTMLElement).queryByRole("list")).toBeNull();
  });
});
