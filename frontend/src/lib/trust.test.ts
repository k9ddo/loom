import { describe, expect, it } from "vitest";
import type { CheckStateOut, MarkOut, TrustClass } from "../api/knowledge";
import { backCount, markTone, mergeChecks, stateWord, trustLabel, trustText, trustWord } from "./trust";

// The trust word of a Library row: marks counted by class, worst first, a `back` mark
// counted nowhere; then what was not checked; else the stewardship state.

const mark = (trust: TrustClass, cause: "code" | "source" = "code"): Pick<MarkOut, "trust" | "cause"> => ({
  trust,
  cause,
});
const check = (repo: string, state: CheckStateOut["state"], reason_text = ""): CheckStateOut => ({
  repo,
  state,
  reason_text,
});

describe("trustWord", () => {
  it("counts a possibly stale mark in a warning word", () => {
    const words = trustWord({ marks: [mark("possibly_stale")] as MarkOut[] }, [], null);
    expect(words).toEqual([{ text: "Possibly stale (1)", tone: "warning" }]);
  });

  it("labels a body change its repository labels, after the possibly stale marks", () => {
    const marks = [mark("code_changed_body"), mark("possibly_stale"), mark("code_changed_body")] as MarkOut[];
    expect(trustText(trustWord({ marks }, [], null))).toBe("Possibly stale (1) · Code changed (body) (2)");
  });

  it("counts moved code last and neutral", () => {
    const words = trustWord({ marks: [mark("code_moved"), mark("code_changed_body")] as MarkOut[] }, [], null);
    expect(words).toEqual([
      { text: "Code changed (body) (1)", tone: "neutral" },
      { text: "Code moved (1)", tone: "neutral" },
    ]);
  });

  it("counts a mark back to its anchored text in no word", () => {
    const marks = [mark("back"), mark("code_moved")] as MarkOut[];
    expect(trustText(trustWord({ marks }, [], "current"))).toBe("Code moved (1)");
    expect(trustWord({ marks: [mark("back")] as MarkOut[] }, [], null)).toEqual([]);
    expect(backCount(marks)).toBe(1);
  });

  it("names a tracked repository that was not checked, with its reason as served", () => {
    const row = { marks: [mark("code_moved")] as MarkOut[], tracks_code_in: ["r1", "r2"] };
    const checked = [check("r1", "not_checked", "no git mirror on this server"), check("r2", "checked")];
    expect(trustText(trustWord(row, checked, null))).toBe("Code moved (1) · Not checked: no git mirror on this server");
  });

  it("composes no reason the server did not word", () => {
    expect(trustWord({ tracks_code_in: ["r1"] }, [check("r1", "behind")], null)).toEqual([]);
  });

  it("ignores the check of a repository the row does not track", () => {
    expect(trustWord({ tracks_code_in: ["r2"] }, [check("r1", "failing", "checks fail")], null)).toEqual([]);
  });

  it("shows the stewardship state only when no code word applies", () => {
    expect(trustWord({ tracks_code_in: ["r1"] }, [check("r1", "checked")], "out_of_date")).toEqual([
      { text: "Changed since review", tone: "warning" },
    ]);
    expect(trustText(trustWord({ marks: [mark("possibly_stale")] as MarkOut[] }, [], "overdue"))).toBe(
      "Possibly stale (1)",
    );
    expect(trustWord({}, [], null)).toEqual([]);
  });
});

describe("trustLabel", () => {
  it("labels each class, a source mark back to its revision apart", () => {
    expect(trustLabel(mark("possibly_stale"))).toBe("Possibly stale");
    expect(trustLabel(mark("code_changed_body"))).toBe("Code changed (body)");
    expect(trustLabel(mark("code_moved"))).toBe("Code moved");
    expect(trustLabel(mark("back"))).toBe("Code back to anchored text");
    expect(trustLabel(mark("back", "source"))).toBe("Source back to the revision it was built from");
    expect(markTone(mark("possibly_stale"))).toBe("warning");
    expect(markTone(mark("back"))).toBe("neutral");
  });
});

describe("mergeChecks", () => {
  it("keeps each repository once, a later page's check standing, and adds the ones it names", () => {
    const merged = mergeChecks(
      [check("r-1", "behind"), check("r-2", "checked")],
      [check("r-1", "checked"), check("r-3", "not_checked", "no git mirror")],
    );
    expect(merged.map((c) => [c.repo, c.state])).toEqual([
      ["r-1", "checked"],
      ["r-2", "checked"],
      ["r-3", "not_checked"],
    ]);
  });
});

describe("stateWord", () => {
  // A vocabulary code ref's states read as an anchor's: `current` as fresh.
  it("words a code ref's states as an anchor's, and a state it does not know as served", () => {
    expect(["current", "renamed", "changed", "missing", "pending", "unresolved"].map(stateWord)).toEqual([
      "Current",
      "Renamed",
      "Changed",
      "Missing",
      "Waiting for a check",
      "Not resolved",
    ]);
    expect(stateWord("split")).toBe("split");
  });
});
