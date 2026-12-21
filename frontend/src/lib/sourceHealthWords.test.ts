import { describe, expect, it } from "vitest";
import { REASON_WORDS, STATE_WORDS as LEG_WORDS } from "./coverageWords";
import {
  boundCell,
  breakerCell,
  breakerReason,
  LIVE_COLUMNS,
  outcomeSummary,
  outcomeWord,
  STATE_WORDS,
  stateWords,
  SYNCED_COLUMNS,
} from "./sourceHealthWords";

describe("columns", () => {
  it("names the synced and the live columns in order, with no in-flight column", () => {
    expect(SYNCED_COLUMNS).toEqual(["Namespace", "Name", "Kind", "State", "Last synced", "Bound", "Rate"]);
    expect(LIVE_COLUMNS).toEqual(["Namespace", "Name", "Engine", "Breaker", "Outcomes (24 h)"]);
  });
});

describe("stateWords", () => {
  it("words each source state, and reads a later one as its code", () => {
    for (const state of ["current", "behind", "not_syncing", "paused", "unknown"])
      expect(stateWords(state)).toBe(STATE_WORDS[state]);
    expect(stateWords("drifting")).toBe("drifting");
    expect(stateWords("constructor")).toBe("constructor");
  });
});

describe("boundCell", () => {
  it("reads the bound as a duration, and a dash with none", () => {
    expect(boundCell(2_700)).toBe("45m 0s");
    expect(boundCell(3 * 86_400)).toBe("3d 0h");
    expect(boundCell(null)).toBe("—");
    expect(boundCell(0)).toBe("—");
  });
});

describe("outcomeWord", () => {
  it("reads a leg state and its reason in the generated coverage words", () => {
    expect(outcomeWord("cut_off:deadline")).toBe(`${LEG_WORDS.cut_off} (${REASON_WORDS.deadline})`);
    expect(outcomeWord("unavailable:timeout")).toBe(`${LEG_WORDS.unavailable} (${REASON_WORDS.timeout})`);
  });

  it("reads a state with no words as its code, and adds nothing for an error code", () => {
    expect(outcomeWord("searched")).toBe("searched");
    expect(outcomeWord("unavailable:BACKEND_UNAVAILABLE")).toBe(LEG_WORDS.unavailable);
    expect(outcomeWord("later_state")).toBe("later_state");
  });
});

describe("outcomeSummary", () => {
  it("sums keys that read alike, keeps the three largest and breaks ties by words", () => {
    const summary = outcomeSummary({
      searched: 120,
      "unavailable:BACKEND_UNAVAILABLE": 3,
      "unavailable:OTHER_CODE": 2,
      "cut_off:deadline": 5,
      refused: 5,
      skipped: 1,
    });
    const cut = `${LEG_WORDS.cut_off} (${REASON_WORDS.deadline})`;
    const [first, second] = [cut, LEG_WORDS.refused].sort((a, b) => a.localeCompare(b));
    expect(summary).toBe(`searched 120 · ${first} 5 · ${second} 5`);
    expect(outcomeSummary({ "unavailable:A": 3, "unavailable:B": 4 })).toBe(`${LEG_WORDS.unavailable} 7`);
  });

  it("reads none with no outcome", () => {
    expect(outcomeSummary({})).toBe("none");
    expect(outcomeSummary({ searched: 0 })).toBe("none");
  });
});

describe("breakerReason", () => {
  it("is the largest failing outcome, never the open breaker's own refusals", () => {
    expect(
      breakerReason({ "unavailable:breaker_open": 40, "unavailable:timeout": 6, rate_limited: 2, searched: 90 }),
    ).toBe(`${LEG_WORDS.unavailable} (${REASON_WORDS.timeout})`);
    expect(breakerReason({ rate_limited: 9, "unavailable:timeout": 2 })).toBe(LEG_WORDS.rate_limited);
  });

  it("is null with no failure", () => {
    expect(breakerReason({ searched: 10, "unavailable:breaker_open": 4 })).toBeNull();
    expect(breakerReason({})).toBeNull();
  });
});

describe("breakerCell", () => {
  const at = "2026-03-01T10:00:00Z";
  it("words a closed and a half open breaker with no time", () => {
    expect(breakerCell({ breaker: "closed", opened_at: null, outcomes_24h: {} })).toEqual({
      words: "Closed",
      since: null,
    });
    expect(breakerCell({ breaker: "half_open", opened_at: at, outcomes_24h: {} })).toEqual({
      words: "Half open",
      since: null,
    });
  });

  it("words an open breaker with its likeliest reason and when it opened", () => {
    expect(breakerCell({ breaker: "open", opened_at: at, outcomes_24h: { "unavailable:timeout": 3 } })).toEqual({
      words: `Open: ${LEG_WORDS.unavailable} (${REASON_WORDS.timeout})`,
      since: at,
    });
    expect(breakerCell({ breaker: "open", opened_at: at, outcomes_24h: { searched: 4 } })).toEqual({
      words: "Open",
      since: at,
    });
  });

  it("reads a later breaker state as its code", () => {
    expect(breakerCell({ breaker: "draining", opened_at: null, outcomes_24h: {} }).words).toBe("draining");
  });
});
