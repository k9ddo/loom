// The one primer section Loom fills on its own initiative, "## Loom: needs
// attention", and the one notice a session start shows the person.
//
// The session-start hook gathers items (one line each for the agent) and
// notices (one sentence for the person) and hands them to `compose`, which
// keeps the section within 3 item lines and 150 tokens, folds what does not
// fit into one "Also waiting" line, and picks at most one notice. Under
// Claude Code's plugin the notice is the hook's systemMessage; any other host
// reads only text, so there it is the section's first line. `dueNotice` tells
// a hook which notice is due before it builds the items.
//
// Pure apart from its marker files. Once and versioned notice markers, and the
// weekly markers of items, live under ~/.loom/state/: the session-start sweep
// removes tmp state files untouched for a day, and a reboot may clear $TMPDIR,
// either of which would show them again. The 24-hour throttle of a repeating
// notice keeps its marker in $TMPDIR, where the daily sweep changes nothing.

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  readCursor,
  readJsonFile,
  removeFile,
  sessionStatePath,
  tmpStatePath,
  writeCursor,
  writeJsonFile,
} from "./tmp-state.mjs";

export const HEADER = "## Loom: needs attention";
export const MAX_LINES = 3; // item lines, not counting "Also waiting" or a trailer
export const MAX_TOKENS = 150; // the whole section, header included
export const MAX_LINE_TOKENS = 40;
export const WEEK_MS = 7 * 24 * 3600 * 1000;
export const NOTICE_INTERVAL_MS = 24 * 3600 * 1000; // a repeating notice's throttle
export const tokensOf = (text) => Math.ceil(String(text).length / 4);
export const countLabel = (n) => (n > 9 ? "9+" : String(n));
/** Markers that must outlive a reboot or a $TMPDIR purge ("once on this machine"). */
export const durableStateDir = (env = process.env) => path.join(env.HOME || os.homedir(), ".loom", "state");

/** @typedef {{slot: 1|2|3|4|5|6, key: string, line: string,
 *             noun: string | [string, string], count?: number, weekly?: boolean,
 *             onRise?: boolean, rise?: number, person?: string,
 *             trailer?: string}} AttentionItem
 *  slot: the order of the section; a slot may supply several items. key: a
 *    stable id for markers.
 *  line: the agent's line, one action, at most MAX_LINE_TOKENS before an
 *    optional trailing link. "" for an item that is only counted in "Also
 *    waiting": it takes no line and is never in `printed`.
 *  noun: the "Also waiting" phrase, or [singular, plural]. Never contains
 *    "waiting": the line reads "Also waiting: 3 memories to review."
 *  count: how many this item stands for in "Also waiting" (default 1).
 *  weekly: printed at most once a week per scope, unless its count rose since.
 *  onRise: printed when never printed in this scope, and again only once its
 *    count rose above the one last printed and that print is a week old.
 *  rise: the number a weekly or onRise item compares with the one last
 *    printed, where it is not the count (default count).
 *  person: the same item worded for the person, a notice of priority 3.
 *  trailer: the slot's instruction, printed once after the slot's last
 *    printed item; the first trailer a printed item of the slot gives wins,
 *    so an item left in "Also waiting" brings no trailer. */

/** @typedef {{priority: 1|2|3|4, key: string, text: string, always?: boolean,
 *             once?: boolean, version?: number, machine?: boolean,
 *             state?: object}} Notice
 *  always: due at every start, with no marker.
 *  once: shown once per (scope, key) on this machine. With `version`, the
 *    marker keeps the highest version shown and the notice shows again only
 *    for a greater one. Without `once`: shown again after NOTICE_INTERVAL_MS,
 *    or sooner when its `state` changed.
 *  machine: with `once`, one marker for the machine instead of one per
 *    scope, for a notice about the plugin rather than a namespace. */

/**
 * The section and the notice of one session start.
 * `systemMessage`: true where the host shows the person a hook's
 * systemMessage (Claude Code's plugin); otherwise the notice becomes the
 * section's first line, "Tell the user once: <text>", and a priority-4
 * notice gives way when it would crowd out slot 1 (`keptNotice`).
 * Returns {section, notice, printed, noticeKey}: `section` is "" with no
 * line; `notice` is the text for the systemMessage ("" without one or when
 * the section holds it); `printed` the keys of the items printed as their own
 * line; `noticeKey` the key of the notice shown, "" for none.
 */
export function compose({
  items = [],
  notices = [],
  systemMessage = false,
  scopeKey = "",
  now = Date.now(),
  tmp = os.tmpdir(),
  durable = durableStateDir(),
} = {}) {
  const where = { scopeKey, now, tmp, durable };
  // Array.prototype.sort is stable: items of one slot keep their order.
  const due = items
    .filter((item) => !shownThisWeek(item, where))
    .map(withLineCapped)
    .sort((a, b) => a.slot - b.slot);
  const chosen = dueNotice([...notices, ...personNotices(due)], where);
  const notice = keptNotice(chosen, { items: due, systemMessage });
  // Marked only once the section keeps it: a notice that gave way is due again next start.
  if (notice) markNoticeShown(notice, where);
  const noticeLine = notice && !systemMessage ? noticeLineOf(notice) : "";
  const { lines, printed } = layout(due, noticeLine);
  for (const item of printed) {
    if (item.weekly || item.onRise) markWeekly(item.key, { scopeKey, count: riseOf(item), now, durable });
  }
  return {
    section: lines.length ? [HEADER, ...lines].join("\n") : "",
    notice: notice && systemMessage ? notice.text : "",
    printed: printed.map((item) => item.key),
    noticeKey: notice ? notice.key : "",
  };
}

/** The notice `compose` chooses from `notices` at this start: the due one with
 *  the lowest priority number, the first given winning a tie; null for none.
 *  Writes no marker, so a hook can ask before it builds the section. `compose`
 *  also offers the first item's `person` text at priority 3, and may still
 *  leave out a priority-4 notice that would crowd slot 1 (`keptNotice`). */
export function dueNotice(
  notices,
  { scopeKey = "", now = Date.now(), tmp = os.tmpdir(), durable = durableStateDir() } = {},
) {
  const where = { scopeKey, now, tmp, durable };
  const byPriority = notices.filter((notice) => notice && notice.text).sort((a, b) => a.priority - b.priority);
  // Markers are read in priority order, only until one is due.
  return byPriority.find((notice) => noticeDue(notice, where)) || null;
}

/** A notice a hook other than the session start shows (a `once` notice keeps
 *  its durable marker per scope and key on this machine), marked shown as it
 *  is returned: {systemMessage: text} where the host shows the person a hook's
 *  systemMessage, else {line: "Tell the user once: <text>"} for the agent to
 *  relay; null when it is not due. */
export function onceNotice(
  notice,
  { systemMessage = false, scopeKey = "", now = Date.now(), tmp = os.tmpdir(), durable = durableStateDir() } = {},
) {
  const where = { scopeKey, now, tmp, durable };
  if (!notice?.text || !noticeDue(notice, where)) return null;
  markNoticeShown(notice, where);
  return systemMessage ? { systemMessage: notice.text } : { line: noticeLineOf(notice) };
}

/** An X3 line for a feature the server cannot serve, naming who fixes it. */
export function gapLine(feature, cause, fix) {
  return `unavailable: ${feature} — ${cause}; ${fix}`;
}

/** An X3 line for a feature the server serves only in part. */
export function partialLine(feature, cause, fix) {
  return `partial: ${feature} — ${cause}; ${fix}`;
}

/** Whether this session already asked the person its one attention question. */
export function questionAsked(sessionId, opts = {}) {
  return readCursor(sessionStatePath("attention-question", sessionId, opts)) > 0;
}

export function markQuestionAsked(sessionId, opts = {}) {
  return writeCursor(sessionStatePath("attention-question", sessionId, opts), Date.now());
}

/** When the weekly item `key` was last marked in this scope (`markWeekly`), in ms; 0
 *  for never. */
export function weeklyShownAt(key, { scopeKey = "", durable = durableStateDir() } = {}) {
  const marker = readJsonFile(weeklyMarkerPath(key, { scopeKey, durable }), null);
  const at = Number(marker?.at);
  return Number.isFinite(at) && at > 0 ? at : 0;
}

/** Mark the weekly item `key` as told in this scope at `now` with `count`: `compose`
 *  does when it prints the item, and a hook whose own read is weekly does once the read
 *  answered with nothing to print. */
export function markWeekly(key, { scopeKey = "", count = 1, now = Date.now(), durable = durableStateDir() } = {}) {
  return writeDurableJson(weeklyMarkerPath(key, { scopeKey, durable }), { at: now, count }, durable);
}

/** Whether the once notice `key` was shown in this scope at `version` or above. */
export function noticeShown(key, version, { scopeKey = "", durable = durableStateDir() } = {}) {
  const marker = readJsonFile(noticeMarkerPath({ key, once: true }, { scopeKey, durable }), null);
  return Boolean(marker) && Number(marker.version) >= version;
}

/** Forget that `key` was shown in this scope (its weekly marker and its
 *  throttle): a count back at zero, so what comes back is told at once. */
export function resetShown(scopeKey, key, { tmp = os.tmpdir(), durable = durableStateDir() } = {}) {
  const where = { scopeKey, tmp, durable };
  removeFile(weeklyMarkerPath(key, where));
  removeFile(noticeMarkerPath({ key }, where));
}

/** Slot 5 and its notice from `conflicts.list {count_only}`'s total: the
 *  agent's line and the person's review notice, both linking the namespace's
 *  review queue. Nothing for no conflict or a URL that does not parse. */
export function conflictsAttention({ count, serverUrl, namespace }) {
  const n = Number(count);
  if (!Number.isSafeInteger(n) || n <= 0 || !namespace) return { items: [], notices: [] };
  let queue;
  try {
    queue = new URL("/admin/review_queue", serverUrl);
    queue.searchParams.set("namespace", namespace);
  } catch {
    return { items: [], notices: [] };
  }
  const subject = n === 1 ? `1 memory in ${namespace} conflicts` : `${n} memories in ${namespace} conflict`;
  return {
    items: [
      {
        slot: 5,
        key: "conflicts",
        line: `${subject}; if a recalled memory looks contradictory, tell the user and link ${queue}.`,
        noun: ["conflicting memory", "conflicting memories"],
        count: n,
        weekly: true,
      },
    ],
    notices: [
      {
        priority: 4,
        key: "conflicts",
        text:
          `Loom memory review needed: ${n === 1 ? "1 conflicted row needs" : `${n.toLocaleString()} conflicted rows need`} attention. ` +
          `Review the namespace queue: ${queue}`,
        state: { count: n },
      },
    ],
  };
}

const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const OFFER_EVERYWHERE = "; offer to apply one everywhere with loom_op memory.apply_everywhere.";

/** Slot 6 from a startup pack's `scoped_ended` ({count, keys}): the memories kept for a
 *  session or branch of this repository that ended since `since` (ms), weekly, naming
 *  as many of the keys as the line holds. Nothing for none, or from an older server,
 *  which answers no such field. */
export function endedScopeAttention({ scopedEnded, since }) {
  const n = Number(scopedEnded?.count);
  if (!Number.isSafeInteger(n) || n <= 0) return [];
  const at = new Date(since);
  const day = `${at.getUTCDate()} ${MONTHS[at.getUTCMonth()]}`;
  const head =
    n === 1 ? `1 session or branch note ended since ${day}` : `${n} session or branch notes ended since ${day}`;
  const lineOf = (keys) => `${head}${keys.length ? ` (${keys.join(", ")})` : ""}${OFFER_EVERYWHERE}`;
  // Quoted, so a key's own commas or brackets read as part of it.
  const keys = Array.isArray(scopedEnded.keys) ? scopedEnded.keys.map((key) => JSON.stringify(String(key))) : [];
  let named = 0;
  while (named < keys.length && tokensOf(lineOf(keys.slice(0, named + 1))) <= MAX_LINE_TOKENS) named += 1;
  return [
    {
      slot: 6,
      key: "scoped-ended",
      line: lineOf(keys.slice(0, named)),
      noun: ["ended session or branch note", "ended session or branch notes"],
      count: n,
      weekly: true,
    },
  ];
}

/** Every session-search gap the `/v1/health` body reports, as `{ key, line }`,
 *  the extraction worker's first; each fix is the operator's. An older server
 *  that reports neither field has none; a fake LLM is no gap (the extraction
 *  worker still writes the turns it keeps). `fake_embedding` is true for the
 *  fake embedder and for one without its key or the fastembed package, each
 *  with its own fix, so its line sends the operator to `loom doctor`, which
 *  names it. */
export function sessionSearchGaps(health) {
  const gaps = [];
  if (health?.extraction_queue_enabled === false) {
    gaps.push({
      key: "gap-extraction",
      line: gapLine(
        "session search over extracted turns",
        "the server's extraction worker is off",
        "the Loom operator sets LOOM_EXTRACTION_QUEUE_ENABLED=true",
      ),
    });
  }
  if (health?.fake_embedding === true) {
    gaps.push({
      key: "gap-embedder",
      line: gapLine(
        "session search by meaning",
        "the server has no embedder that embeds by meaning",
        "the Loom operator fixes the embedder problem `loom doctor` names",
      ),
    });
  }
  return gaps;
}

/** Slot 6 from the `/v1/health` body: the first session-search gap
 *  (`sessionSearchGaps`); the client status check lists them all. */
export function serverGaps(health) {
  const [first] = sessionSearchGaps(health);
  return first ? [{ slot: 6, ...first, noun: ["operator gap", "operator gaps"], weekly: true }] : [];
}

// --- markers ------------------------------------------------------------------

const countOf = (item) => item.count ?? 1;
const riseOf = (item) => item.rise ?? countOf(item);

function weeklyMarkerPath(key, { scopeKey, durable }) {
  return tmpStatePath("attention-weekly", `${scopeKey}|${key}`, { tmp: durable });
}

function noticeMarkerPath(notice, { scopeKey, tmp, durable }) {
  const key = notice.once && notice.machine ? notice.key : `${scopeKey}|${notice.key}`;
  return tmpStatePath("attention-notice", key, { tmp: notice.once ? durable : tmp });
}

/** writeJsonFile into a directory that may not exist yet, created 0700. */
export function writeDurableJson(file, value, dir) {
  try {
    fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  } catch {
    return false; // writeJsonFile would fail too
  }
  return writeJsonFile(file, value);
}

/** A weekly item printed less than a week ago with a count at least as high; an
 *  onRise item printed before, unless its count rose since and that print is a
 *  week old. */
function shownThisWeek(item, where) {
  if (!item.weekly && !item.onRise) return false;
  const marker = readJsonFile(weeklyMarkerPath(item.key, where), null);
  if (!marker) return false;
  const age = where.now - Number(marker.at);
  const weekOld = !(age >= 0 && age < WEEK_MS);
  if (item.onRise) return !(riseOf(item) > Number(marker.count) && weekOld);
  return !weekOld && Number(marker.count) >= riseOf(item);
}

function noticeDue(notice, where) {
  if (notice.always) return true;
  const marker = readJsonFile(noticeMarkerPath(notice, where), null);
  if (!marker) return true;
  // A once notice shows again only for a version above the one it showed.
  if (notice.once) return notice.version !== undefined && !(Number(marker.version) >= notice.version);
  const age = where.now - Number(marker.notified_at);
  const recent = age >= 0 && age < NOTICE_INTERVAL_MS;
  const sameState = Object.entries(notice.state || {}).every(([field, value]) => marker[field] === value);
  return !(recent && sameState);
}

function markNoticeShown(notice, where) {
  if (notice.always) return;
  const file = noticeMarkerPath(notice, where);
  if (notice.once) writeDurableJson(file, { at: where.now, version: notice.version }, where.durable);
  // The throttle keeps the shape the review notice kept: its state and when it was shown.
  else writeJsonFile(file, { ...notice.state, notified_at: where.now });
}

// --- the notice -----------------------------------------------------------------

/** The first item with words for the person is a notice of priority 3. */
function personNotices(items) {
  const item = items.find((candidate) => candidate.person);
  return item ? [{ priority: 3, key: item.key, text: item.person }] : [];
}

/** A notice as the line that makes the agent say it, where no host shows it. */
export const noticeLineOf = (notice) => `Tell the user once: ${notice.text}`;

/** The chosen notice, or null when it gives way to slot 1. Where the notice
 *  is the section's first line (no systemMessage), a priority-4 notice gives
 *  way when it leaves no room for the first slot-1 item line and its
 *  trailer: slot 1 is what the agent must hear first. The notice line and
 *  one item line are always within MAX_LINES, so only the tokens can stop
 *  them. */
function keptNotice(notice, { items, systemMessage }) {
  if (!notice || systemMessage || notice.priority !== 4) return notice;
  const firstOfSlotOne = items.find((item) => item.slot === 1 && item.line);
  if (!firstOfSlotOne) return notice;
  return fits(render([noticeLineOf(notice)], [firstOfSlotOne], [])) ? notice : null;
}

// --- the lines ------------------------------------------------------------------

// A line may end with one link; the line cap and its cut leave it whole.
const TRAILING_LINK_RE = /\shttps?:\/\/\S+$/;

/** The item with its line cut at a word to MAX_LINE_TOKENS, link apart. */
function withLineCapped(item) {
  const link = TRAILING_LINK_RE.exec(item.line);
  const text = link ? item.line.slice(0, link.index) : item.line;
  if (tokensOf(text) <= MAX_LINE_TOKENS) return item;
  // One character is left for the ellipsis.
  const cut = text.slice(0, MAX_LINE_TOKENS * 4 - 1);
  const space = cut.lastIndexOf(" ");
  const line = `${space > 0 ? cut.slice(0, space) : cut}…${link ? link[0] : ""}`;
  return { ...item, line };
}

const fits = (lines) => tokensOf([HEADER, ...lines].join("\n")) <= MAX_TOKENS;

/** Each slot's trailer: the first one a printed item of the slot gives. */
function trailersOf(items) {
  const trailers = new Map();
  for (const item of items) {
    if (item.trailer && !trailers.has(item.slot)) trailers.set(item.slot, item.trailer);
  }
  return trailers;
}

/** Item lines in order while there is a line and token budget for them, each
 *  with its slot's trailer after the slot's last printed item, and one line
 *  at most from slot 6; the rest, items with no line among them, counted in
 *  one "Also waiting" line. */
function layout(items, noticeLine) {
  const first = noticeLine ? [noticeLine] : [];
  const printed = [];
  for (const item of items) {
    if (!item.line) continue; // only counted in "Also waiting"; takes no line
    // Slot 6 (operator gaps, user-correction offers, native memory, ended notes) prints
    // one line: its first item's.
    if (item.slot === 6 && printed.some((shown) => shown.slot === 6)) continue;
    if (first.length + printed.length >= MAX_LINES) break;
    if (!fits(render(first, [...printed, item], []))) break;
    printed.push(item);
  }
  // Every item not printed, still in slot order.
  const unprinted = () => items.filter((item) => !printed.includes(item));
  let rest = unprinted();
  const overflows = () => rest.length > 0 && !fits(render(first, printed, rest));
  // An "Also waiting" line that does not fit takes the last item line's place,
  // but never a slot-1 line: slot 1's items are left out of the rest of the
  // primer, so a folded one would be shown nowhere.
  while (overflows() && printed.length && printed.at(-1).slot !== 1) {
    printed.pop();
    rest = unprinted();
  }
  // Then it leaves out the noun group of its last item, the highest slot's,
  // until it fits or has no group left.
  while (overflows()) {
    const [lastNoun] = nounsOf(rest.at(-1));
    rest = rest.filter((item) => nounsOf(item)[0] !== lastNoun);
  }
  return { lines: render(first, printed, rest), printed };
}

function render(first, printed, rest) {
  const trailers = trailersOf(printed);
  const lines = [...first];
  printed.forEach((item, i) => {
    lines.push(item.line);
    const lastOfSlot = printed[i + 1]?.slot !== item.slot;
    if (lastOfSlot && trailers.has(item.slot)) lines.push(trailers.get(item.slot));
  });
  if (rest.length) lines.push(alsoWaiting(rest));
  return lines;
}

/** An item's [singular, plural] noun; a plain string is both. */
const nounsOf = (item) => (Array.isArray(item.noun) ? item.noun : [item.noun, item.noun]);

/** "Also waiting: 3 memories to review; 1 conflicting memory." Items of one
 *  noun are counted together. */
function alsoWaiting(items) {
  const totals = new Map(); // singular noun -> {plural, count}
  for (const item of items) {
    const [singular, plural] = nounsOf(item);
    const total = totals.get(singular) || { plural, count: 0 };
    total.count += countOf(item);
    totals.set(singular, total);
  }
  const parts = [...totals].map(
    ([singular, { plural, count }]) => `${countLabel(count)} ${count === 1 ? singular : plural}`,
  );
  return `Also waiting: ${parts.join("; ")}.`;
}
