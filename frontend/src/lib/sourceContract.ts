// A source's contract in words: its rung of the mode ladder and its capability words.
// Pure: no request, no view. A rung prints one way on every surface, held to
// sdk/testdata/rung_text_vectors.json beside the server's and the CLI's form.
import type { RungView, WordView } from "../api/catalog";
import { listTimeTitle } from "./format";

/** A rung as the CLI and the server print it: "cache(900s)", "rolling(28)", or its name. */
export function rungText(rung: RungView): string {
  if (rung.name === "cache" && rung.ttl_s) return `cache(${rung.ttl_s}s)`;
  if (rung.name === "rolling" && rung.days) return `rolling(${rung.days})`;
  return rung.name;
}

/** A cache's time to live in whole hours, else whole minutes, else seconds. */
function ttlWords(s: number): string {
  if (s % 3600 === 0) return `${s / 3600} h`;
  if (s % 60 === 0) return `${s / 60} min`;
  return `${s} s`;
}

/** A rung in words: "cache (15 min)", "rolling (28 days)", "rolling (1 day)", or its name. */
export function rungWords(rung: RungView): string {
  if (rung.name === "cache" && rung.ttl_s) return `cache (${ttlWords(rung.ttl_s)})`;
  if (rung.name === "rolling" && rung.days) return `rolling (${rung.days} ${rung.days === 1 ? "day" : "days"})`;
  return rung.name;
}

/** A capability word's state: "proven <date>", "declared, not proven" or "—", then why it is
 *  unproven when the server says (to an admin alone). */
export function wordLine(view: WordView): string {
  const state = view.proven
    ? view.proven_at
      ? `proven ${listTimeTitle(view.proven_at)}`
      : "proven"
    : view.declared
      ? "declared, not proven"
      : "—";
  return view.reason ? `${state} (${view.reason})` : state;
}
