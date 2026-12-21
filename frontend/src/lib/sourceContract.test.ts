// A rung prints one way on every surface: the dashboard's text and words are held to the
// vectors the server's and the CLI's tests read, sdk/testdata/rung_text_vectors.json.
import { describe, expect, it } from "vitest";
import type { RungView } from "../api/catalog";
import vectors from "../../../sdk/testdata/rung_text_vectors.json";
import { rungText, rungWords, wordLine } from "./sourceContract";

// The vectors the server's and the CLI's tests read, from the repository root.
const VECTORS: readonly { rung: RungView; text: string; words: string }[] = vectors;

describe("rungText and rungWords", () => {
  // Fails when the dashboard prints a rung otherwise than the server and the CLI do.
  it("print every vector's text and words", () => {
    expect(VECTORS.length).toBeGreaterThan(0);
    for (const { rung, text, words } of VECTORS) {
      expect(rungText(rung), JSON.stringify(rung)).toBe(text);
      expect(rungWords(rung), JSON.stringify(rung)).toBe(words);
    }
  });

  // Fails when a rung a later server adds prints as anything but its name.
  it("prints an unknown rung as its name", () => {
    const rung = { name: "delegated", days: null, ttl_s: null };
    expect(rungText(rung)).toBe("delegated");
    expect(rungWords(rung)).toBe("delegated");
  });
});

describe("wordLine", () => {
  // Fails when a word's state reads otherwise, or a reason the server did not send shows.
  it("words a capability word's state", () => {
    expect(wordLine({ declared: true, proven: false, proven_at: null, reason: "" })).toBe("declared, not proven");
    expect(wordLine({ declared: false, proven: false, proven_at: null, reason: "" })).toBe("—");
    expect(wordLine({ declared: true, proven: true, proven_at: null, reason: "" })).toBe("proven");
    expect(wordLine({ declared: true, proven: false, proven_at: null, reason: "no_report" })).toBe(
      "declared, not proven (no_report)",
    );
  });
});
