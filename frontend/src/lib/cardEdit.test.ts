// The Edit card dialog's draft: the examples' text checked as a JSON list with the place a
// parse stops, the change a save sends (only what differs, emptied values as "" or []),
// and the stored card once a server took all but the fields it ignored.
import { describe, expect, it } from "vitest";
import { afterSave, cardChanges, draftOf, parseExamplesText, storedCard } from "./cardEdit";

const STORED = storedCard({
  description: "Holds runbooks.",
  tags: ["team:ops"],
  authority: "primary",
  examples: [{ query: "Who is on call?", tags: [], fields: [] }],
  lifecycle: { status: "current", archived_on: "2027-01-31", preferred: ["handbook"] },
  item_descriptions: { "channel:C1": "Escalations." },
  item_tags: { "channel:C1": ["topic:escalation"] },
});

describe("parseExamplesText", () => {
  // Fails when a parse error is not placed at its line and column, or the list's shape and
  // bound are not checked.
  it.each([
    ['[\n  {"query": "a"},\n  oops\n]', "Examples are not valid JSON at line 3, column 3."],
    // A string broken across lines: its opening quote.
    ['[{"query": "a\nb"}]', "Examples are not valid JSON at line 1, column 12."],
    ['[{"query": "a"} {"query": "b"}]', "Examples are not valid JSON at line 1, column 17."],
    ['[{"query": "a"}', "Examples are not valid JSON at line 1, column 16."],
    ['[{"query": "a"}] x', "Examples are not valid JSON at line 1, column 18."],
    ['{"query": "a"}', 'Examples are a JSON list of objects, such as [{"query": "…"}].'],
    ["[1]", 'Examples are a JSON list of objects, such as [{"query": "…"}].'],
    [JSON.stringify(Array(6).fill({ query: "a" })), "At most 5 examples."],
  ])("refuses %j", (text, error) => {
    expect(parseExamplesText(text)).toEqual({ error });
  });

  it("reads a list of objects, and empty text as none", () => {
    expect(parseExamplesText('[{"query": "a", "fields": ["label"]}]')).toEqual({
      examples: [{ query: "a", fields: ["label"] }],
    });
    expect(parseExamplesText("  ")).toEqual({ examples: [] });
  });
});

describe("cardChanges and afterSave", () => {
  // Fails when an unchanged field is sent, an emptied one is not sent as "" or [], or an
  // item's emptied entry is not sent for its key alone.
  it("sends only what changed", () => {
    const draft = draftOf(STORED);
    expect(cardChanges(STORED, draft)).toEqual({ changes: {}, problem: "" });
    const edited = {
      ...draft,
      description: "",
      tags: [],
      preferred: "",
      item_descriptions: { "channel:C1": "", "channel:C2": "" },
      item_tags: { "channel:C1": "topic:escalation", "channel:C2": "team:ops, team:ops" },
    };
    expect(cardChanges(STORED, edited)).toEqual({
      problem: "",
      changes: {
        description: "",
        tags: [],
        preferred_sources: [],
        item_descriptions: { "channel:C1": "" },
        item_tags: { "channel:C2": ["team:ops"] },
      },
    });
    expect(cardChanges(STORED, { ...draft, examples: "[" }).changes).toEqual({});
  });

  // Fails when a field the server ignored is taken as stored, or a removed item entry stays.
  it("keeps the stored values of ignored fields", () => {
    const after = afterSave(
      STORED,
      { description: "New.", authority: "unrated", item_descriptions: { "channel:C1": "" } },
      ["authority"],
    );
    expect(after.description).toBe("New.");
    expect(after.authority).toBe("primary");
    expect(after.item_descriptions).toEqual({});
    expect(after.item_tags).toEqual(STORED.item_tags);
  });
});
