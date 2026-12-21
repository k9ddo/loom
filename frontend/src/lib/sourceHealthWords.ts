// The words of Health → Sources: a source's state and bound, and a live registration's
// breaker and outcomes. A leg state and a reason are worded only by the generated coverage
// module, the one wording of coverage, read through `coverage.` so its STATE_WORDS (leg
// states) stays apart from this module's (source states). Pure: no request, no view.
import * as coverage from "./coverageWords";
import { fmtDuration } from "./duration";

/** The synced sources' columns, in order. A later column shows a field none of these does. */
export const SYNCED_COLUMNS = ["Namespace", "Name", "Kind", "State", "Last synced", "Bound", "Rate"] as const;
/** The live sources' columns, in order. No in-flight count: each process holds its own. */
export const LIVE_COLUMNS = ["Namespace", "Name", "Engine", "Breaker", "Outcomes (24 h)"] as const;

/** How current a source's copies are, as a read's coverage and the catalogue card judge it. */
export const STATE_WORDS: Readonly<Record<string, string>> = {
  current: "Current",
  behind: "Behind",
  not_syncing: "Not syncing",
  paused: "Paused",
  unknown: "Unknown",
};

/** Characters of a last error shown before "Show all". */
export const DETAIL_CUT = 120;

// A code's words, or undefined when it has none; own keys only ("constructor" has none).
function own(words: Readonly<Record<string, string>>, code: string): string | undefined {
  return Object.hasOwn(words, code) ? words[code] : undefined;
}

/** A source state's words; a state a later server sends reads as its code. */
export function stateWords(state: string): string {
  return own(STATE_WORDS, state) ?? state;
}

/** The age a source's copies may reach before it reads as behind, in the dashboard's one
 *  duration format: "3h 0m"; "—" with none. */
export function boundCell(boundS: number | null): string {
  return boundS != null && boundS > 0 ? fmtDuration(boundS * 1000) : "—";
}

/** A live outcome key, "<state>" or "<state>:<reason>", in the summary sentence's words: the
 *  state's words (a state with none, as searched, reads as its code), then the reason's in
 *  parentheses when it has words; an error code adds nothing. */
export function outcomeWord(key: string): string {
  const at = key.indexOf(":");
  const state = at < 0 ? key : key.slice(0, at);
  const reason = at < 0 ? "" : own(coverage.REASON_WORDS, key.slice(at + 1));
  const words = own(coverage.STATE_WORDS, state) ?? state;
  return reason ? `${words} (${reason})` : words;
}

// Outcomes by their words, counts summed over keys that read alike, the largest first and
// ties by words; only the keys `keep` keeps.
function ranked(outcomes: Readonly<Record<string, number>>, keep: (key: string) => boolean): [string, number][] {
  const summed = new Map<string, number>();
  for (const [key, n] of Object.entries(outcomes)) {
    if (n <= 0 || !keep(key)) continue;
    const words = outcomeWord(key);
    summed.set(words, (summed.get(words) ?? 0) + n);
  }
  return [...summed].sort(([a, m], [b, n]) => n - m || a.localeCompare(b));
}

/** The `top` largest outcomes: "searched 120 · unavailable (timed out) 4"; "none" with none. */
export function outcomeSummary(outcomes: Readonly<Record<string, number>>, top = 3): string {
  const shown = ranked(outcomes, () => true).slice(0, top);
  return shown.length ? shown.map(([words, n]) => `${words} ${n}`).join(" · ") : "none";
}

// The leg states of a failed call; a leg the open breaker refused is its effect, not a cause.
const FAILING = new Set(["unavailable", "rate_limited"]);
const BREAKER_OPEN = "unavailable:breaker_open";

/** Why a breaker opened, most likely: the largest failing outcome of the last day, worded;
 *  null with none. */
export function breakerReason(outcomes: Readonly<Record<string, number>>): string | null {
  const failed = ranked(outcomes, (key) => key !== BREAKER_OPEN && FAILING.has(key.split(":", 1)[0]));
  return failed[0]?.[0] ?? null;
}

const BREAKER_WORDS: Readonly<Record<string, string>> = { closed: "Closed", half_open: "Half open" };

/** A breaker's cell: "Closed", "Half open", or "Open: <its likeliest reason>" with the time
 *  it opened as `since`; a state a later server sends reads as its code. */
export function breakerCell(row: {
  breaker: string;
  opened_at: string | null;
  outcomes_24h: Readonly<Record<string, number>>;
}): { words: string; since: string | null } {
  if (row.breaker === "open") {
    const reason = breakerReason(row.outcomes_24h);
    return { words: reason ? `Open: ${reason}` : "Open", since: row.opened_at };
  }
  return { words: own(BREAKER_WORDS, row.breaker) ?? row.breaker, since: null };
}
