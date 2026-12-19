import "./temp-home.mjs";
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  HEADER,
  MAX_LINE_TOKENS,
  MAX_LINES,
  MAX_TOKENS,
  NOTICE_INTERVAL_MS,
  WEEK_MS,
  compose,
  conflictsAttention,
  countLabel,
  dueNotice,
  durableStateDir,
  endedScopeAttention,
  gapLine,
  markQuestionAsked,
  noticeShown,
  onceNotice,
  partialLine,
  questionAsked,
  resetShown,
  serverGaps,
  sessionSearchGaps,
  tokensOf,
  weeklyShownAt,
} from "../lib/attention.mjs";
import { namespaceNotices, namespaceStateFrom } from "../lib/recording.mjs";
import { START_LOST_NOTICE, SWITCHES_NOTICE } from "../lib/session-switches.mjs";

const SCOPE = "https://loom.example|acme|team";
const NOW = 1_000_000_000_000;
const HOUR = 3600 * 1000;

/** A fresh tmp dir and ~/.loom/state for one test, removed after it. */
function dirs(t) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "loom-attention-"));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  const tmp = path.join(root, "tmp");
  fs.mkdirSync(tmp);
  return { tmp, durable: path.join(root, "home", ".loom", "state") };
}

/** compose in this test's directories and scope, at NOW unless told. */
const composer =
  (where) =>
  ({ now = NOW, ...rest }) =>
    compose({ scopeKey: SCOPE, now, ...where, ...rest });

const item = (slot, key, extra = {}) => ({ slot, key, line: `Do ${key}.`, noun: ["thing", "things"], ...extra });
const sectionLines = (section) => section.split("\n").slice(1);
/** A line of `tokens` tokens by tokensOf, words of four characters. */
const wordsOf = (tokens) => "abc ".repeat(tokens).trimEnd() + ".";

test("three item lines in slot order, the rest counted in one Also waiting line", (t) => {
  const run = composer(dirs(t));
  const out = run({
    items: [
      item(4, "d", { noun: "plan entry", count: 7 }),
      item(1, "a"),
      item(4, "e", { noun: "plan entry", count: 5 }),
      item(2, "b"),
      item(3, "c"),
      item(6, "f", { noun: ["operator gap", "operator gaps"] }),
    ],
  });
  assert.deepEqual(out.section.split("\n"), [
    HEADER,
    "Do a.",
    "Do b.",
    "Do c.",
    "Also waiting: 9+ plan entry; 1 operator gap.",
  ]);
  assert.deepEqual(out.printed, ["a", "b", "c"]);
  assert.equal(out.notice, "");
  assert.equal(out.noticeKey, "");
  assert.equal(countLabel(9), "9");
  assert.equal(countLabel(10), "9+");
});

test("nothing to say is no section", (t) => {
  const out = composer(dirs(t))({ items: [] });
  assert.deepEqual(out, { section: "", notice: "", printed: [], noticeKey: "" });
});

test("items keep their order inside a slot, and the slot's first trailer follows its last printed item", (t) => {
  const run = composer(dirs(t));
  const out = run({
    items: [item(2, "c"), item(1, "a", { trailer: "Then ask the user." }), item(1, "b", { trailer: "Ignored." })],
  });
  assert.deepEqual(sectionLines(out.section), ["Do a.", "Do b.", "Then ask the user.", "Do c."]);
  assert.deepEqual(out.printed, ["a", "b", "c"]);
});

test("an item of a slot with a trailer prints only when the trailer fits too", (t) => {
  const run = composer(dirs(t));
  const trailer = wordsOf(70);
  const out = run({
    items: [item(1, "a", { line: wordsOf(38), trailer }), item(1, "b", { line: wordsOf(38) })],
  });
  assert.deepEqual(sectionLines(out.section), [wordsOf(38), trailer, "Also waiting: 1 thing."]);
  assert.deepEqual(out.printed, ["a"]);
  assert.ok(tokensOf(out.section) <= MAX_TOKENS);
});

test("an item left in Also waiting brings no trailer: slot 6 prints its first item only", (t) => {
  const run = composer(dirs(t));
  const gap = item(6, "gap", { noun: ["operator gap", "operator gaps"] });
  const offer = item(6, "offer", { trailer: "Answer with accept or decline.", noun: ["offer", "offers"] });
  const out = run({ items: [gap, offer] });
  assert.deepEqual(sectionLines(out.section), ["Do gap.", "Also waiting: 1 offer."]);
  assert.deepEqual(out.printed, ["gap"]);
});

test("the Also waiting line takes the last item line's place when it would not fit", (t) => {
  const run = composer(dirs(t));
  // Three of these fit in 148 tokens; the Also waiting line would bring them to 154.
  const long = (slot, key) => item(slot, key, { line: `${wordsOf(40)} https://x.example/abcdefgh.` });
  const out = run({ items: [long(1, "a"), long(2, "b"), long(2, "c"), long(2, "d")] });
  assert.ok(tokensOf(out.section) <= MAX_TOKENS, out.section);
  assert.deepEqual(out.printed, ["a", "b"]);
  assert.equal(sectionLines(out.section).at(-1), "Also waiting: 2 things.");
});

test("a slot's trailer goes with its last item line into Also waiting", (t) => {
  const run = composer(dirs(t));
  // a, b and b's trailer take 149 tokens, so "Also waiting: 1 thing." for c does not fit.
  const out = run({
    items: [
      item(1, "a", { line: wordsOf(38) }),
      item(2, "b", { line: wordsOf(38), trailer: wordsOf(66) }),
      item(3, "c", { line: wordsOf(30) }),
    ],
  });
  assert.deepEqual(sectionLines(out.section), [wordsOf(38), "Also waiting: 2 things."]);
  assert.deepEqual(out.printed, ["a"]);
});

test("count-only item: an item with no line takes none, is counted in Also waiting and is not printed", (t) => {
  const run = composer(dirs(t));
  const nouns = ["out-of-date memory", "out-of-date memories"];
  const out = run({
    items: [
      item(1, "a", { noun: nouns }),
      item(1, "rest", { line: "", noun: nouns, count: 4 }),
      item(2, "b"),
      item(3, "c"),
      item(4, "d", { noun: nouns }),
    ],
  });
  assert.deepEqual(sectionLines(out.section), ["Do a.", "Do b.", "Do c.", "Also waiting: 5 out-of-date memories."]);
  assert.deepEqual(out.printed, ["a", "b", "c"]);
  const alone = run({ items: [item(2, "offer", { line: "", noun: "memories that could become rules", count: 3 })] });
  assert.deepEqual(alone, {
    section: `${HEADER}\nAlso waiting: 3 memories that could become rules.`,
    notice: "",
    printed: [],
    noticeKey: "",
  });
});

test("slot 1 never folds: Also waiting drops its groups from the highest slot down, then itself", (t) => {
  const run = composer(dirs(t));
  const leftovers = [
    item(2, "review", { line: wordsOf(30), noun: ["memory to review", "memories to review"], count: 3 }),
    item(4, "offer", { line: wordsOf(30), noun: "memories that could become rules", count: 5 }),
    item(5, "conflicts", { line: wordsOf(30), noun: ["conflicting memory", "conflicting memories"], count: 12 }),
    item(6, "gap", { line: wordsOf(30), noun: ["operator gap", "operator gaps"] }),
  ];
  const withTrailer = (trailer) =>
    run({ items: [item(1, "a", { line: wordsOf(38), trailer }), item(1, "b", { line: wordsOf(38) }), ...leftovers] });
  // The slot-1 lines and their trailer take 132 tokens. The 18 left hold neither
  // four groups nor three: the slot-6 and slot-5 groups go, the slot-1 lines stay.
  const some = withTrailer(wordsOf(49));
  assert.equal(tokensOf(some.section.split("\n").slice(0, 4).join("\n")), 132);
  assert.deepEqual(sectionLines(some.section), [
    wordsOf(38),
    wordsOf(38),
    wordsOf(49),
    "Also waiting: 3 memories to review; 5 memories that could become rules.",
  ]);
  assert.deepEqual(some.printed, ["a", "b"]);
  assert.ok(tokensOf(some.section) <= MAX_TOKENS);
  // With 7 tokens left no group fits: no Also waiting line, and still both slot-1 lines.
  const none = withTrailer(wordsOf(60));
  assert.deepEqual(sectionLines(none.section), [wordsOf(38), wordsOf(38), wordsOf(60)]);
  assert.deepEqual(none.printed, ["a", "b"]);
});

test("with no item line printed, an Also waiting line that does not fit is left out", (t) => {
  const run = composer(dirs(t));
  // A Codex notice line of 135 tokens leaves room for no item line and no Also waiting line.
  const out = run({
    items: [item(5, "conflicts", { line: wordsOf(30), noun: ["conflicting memory", "conflicting memories"] })],
    notices: [{ priority: 1, key: "long", text: wordsOf(130), once: true }],
  });
  assert.deepEqual(sectionLines(out.section), [`Tell the user once: ${wordsOf(130)}`]);
  assert.deepEqual(out.printed, []);
  assert.ok(tokensOf(out.section) <= MAX_TOKENS);
});

test("a line over the cap is cut at a word; a trailing link is never cut and is outside the cap", (t) => {
  const run = composer(dirs(t));
  const link = " https://loom.example/admin/review_queue?namespace=team.";
  const printed = (line) => sectionLines(run({ items: [item(1, "x", { line })] }).section)[0];
  const cut = printed(wordsOf(60));
  const linked = printed(`${wordsOf(39)}${link}`);
  const cutLinked = printed(`${wordsOf(60)}${link}`);
  assert.ok(cut.endsWith("abc…"), cut);
  assert.ok(tokensOf(cut) <= MAX_LINE_TOKENS);
  assert.equal(linked, `${wordsOf(39)}${link}`);
  assert.ok(cutLinked.endsWith(`abc…${link}`), cutLinked);
  assert.ok(tokensOf(cutLinked.slice(0, -link.length)) <= MAX_LINE_TOKENS);
});

test("the built-in lines need no cut and no noun says waiting", () => {
  const conflicts = conflictsAttention({
    count: 123,
    serverUrl: "https://loom.example.com",
    namespace: "a-namespace-of-24-chars-",
  });
  const items = [
    ...conflicts.items,
    ...serverGaps({ extraction_queue_enabled: false }),
    ...serverGaps({ fake_embedding: true }),
  ];
  assert.equal(items.length, 3);
  for (const { line, noun } of items) {
    const text = line.replace(/\shttps?:\/\/\S+$/, "");
    assert.ok(tokensOf(text) <= MAX_LINE_TOKENS, `${tokensOf(text)} tokens: ${text}`);
    for (const word of [noun].flat()) assert.doesNotMatch(word, /waiting|attention/);
  }
});

test("the conflicts line and review notice link the namespace's review queue", () => {
  const { items, notices } = conflictsAttention({
    count: 8,
    serverUrl: "https://loom.example/base/",
    namespace: "team space",
  });
  const queue = "https://loom.example/admin/review_queue?namespace=team+space";
  assert.equal(
    items[0].line,
    `8 memories in team space conflict; if a recalled memory looks contradictory, tell the user and link ${queue}.`,
  );
  assert.deepEqual([items[0].slot, items[0].count, items[0].weekly], [5, 8, true]);
  assert.equal(
    notices[0].text,
    `Loom memory review needed: 8 conflicted rows need attention. Review the namespace queue: ${queue}`,
  );
  assert.deepEqual([notices[0].priority, notices[0].state], [4, { count: 8 }]);
  const one = conflictsAttention({ count: 1, serverUrl: "https://loom.example", namespace: "team" });
  assert.match(one.items[0].line, /^1 memory in team conflicts;/);
  assert.match(one.notices[0].text, /^Loom memory review needed: 1 conflicted row needs attention\. /);
});

test("no conflicts line or notice for an empty, invalid or unscoped count", () => {
  const none = { items: [], notices: [] };
  const base = { serverUrl: "https://loom.example", namespace: "team" };
  for (const count of [0, -1, "not a count", null, undefined, 1.5]) {
    assert.deepEqual(conflictsAttention({ ...base, count }), none, String(count));
  }
  assert.deepEqual(conflictsAttention({ serverUrl: base.serverUrl, count: 2 }), none);
  assert.deepEqual(conflictsAttention({ serverUrl: "not a url", namespace: "team", count: 2 }), none);
});

test("conflicts weekly unless risen: an unchanged count prints no line until a week passes", (t) => {
  const run = composer(dirs(t));
  const conflicts = (count) =>
    conflictsAttention({ count, serverUrl: "https://loom.example", namespace: "team" }).items;
  assert.deepEqual(run({ items: conflicts(3) }).printed, ["conflicts"]);
  assert.equal(run({ items: conflicts(3), now: NOW + HOUR }).section, "");
  assert.equal(run({ items: conflicts(2), now: NOW + 2 * HOUR }).section, "", "a lower count is not news");
  assert.deepEqual(run({ items: conflicts(4), now: NOW + 3 * HOUR }).printed, ["conflicts"], "a rise is");
  assert.equal(run({ items: conflicts(4), now: NOW + 4 * HOUR }).section, "");
  assert.deepEqual(run({ items: conflicts(4), now: NOW + 3 * HOUR + WEEK_MS }).printed, ["conflicts"]);
});

test("onRise: printed once, then again only when its rise grew and the last print is a week old", (t) => {
  const run = composer(dirs(t));
  const offer = (rise) => [item(6, "user-correction:uc_1", { rise, onRise: true })];
  assert.deepEqual(run({ items: offer(2) }).printed, ["user-correction:uc_1"]);
  assert.equal(run({ items: offer(2), now: NOW + 2 * WEEK_MS }).section, "", "an unchanged count is never again");
  assert.equal(run({ items: offer(3), now: NOW + HOUR }).section, "", "a rise within the week waits");
  assert.deepEqual(run({ items: offer(3), now: NOW + WEEK_MS }).printed, ["user-correction:uc_1"]);
  assert.equal(run({ items: offer(3), now: NOW + 3 * WEEK_MS }).section, "");
  assert.equal(run({ items: offer(2), now: NOW + 4 * WEEK_MS }).section, "", "a lower count is not news");
});

test("an onRise item folded into Also waiting is printed at a later start", (t) => {
  const run = composer(dirs(t));
  const filler = ["a", "b", "c"].map((key) => item(1, key));
  const offer = item(6, "user-correction:uc_1", { rise: 2, onRise: true });
  assert.match(run({ items: [...filler, offer] }).section, /Also waiting: 1 thing\.$/, "counted once, not by its rise");
  assert.deepEqual(run({ items: [offer], now: NOW + HOUR }).printed, ["user-correction:uc_1"]);
});

test("noticeShown: a once notice shown in this scope at the version asked or above", (t) => {
  const where = dirs(t);
  const run = composer(where);
  const notice = (version) => ({ priority: 3, key: "counted", text: "Counted.", once: true, version });
  const shown = (version, scopeKey = SCOPE) => noticeShown("counted", version, { scopeKey, durable: where.durable });
  assert.equal(shown(1), false);
  run({ notices: [{ priority: 1, key: "first", text: "First.", once: true }, notice(1)] });
  assert.equal(shown(1), false, "a notice that waited for a later start was not shown");
  run({ notices: [notice(1)] });
  assert.equal(shown(1), true);
  assert.equal(shown(2), false);
  assert.equal(shown(1, "https://other.example|acme|team"), false, "per scope");
});

test("onceNotice: once per machine, as the systemMessage or the line the agent relays", (t) => {
  const where = dirs(t);
  const notice = { key: "docs-off:r1", text: "Docs are off.", once: true, machine: true };
  assert.deepEqual(onceNotice(notice, { ...where, systemMessage: true }), { systemMessage: "Docs are off." });
  assert.equal(onceNotice(notice, where), null, "shown on this machine");
  assert.equal(onceNotice(notice, { ...where, scopeKey: "https://other.example|acme|team" }), null, "in every scope");
  const other = { ...notice, key: "docs-off:r2" };
  assert.deepEqual(onceNotice(other, where), { line: "Tell the user once: Docs are off." });
  assert.equal(onceNotice({ ...other, key: "docs-off:r3", text: "" }, where), null, "no text, no notice");
});

test("a weekly item folded into Also waiting is not marked as printed", (t) => {
  const run = composer(dirs(t));
  const filler = ["a", "b", "c"].map((key) => item(1, key));
  const gap = serverGaps({ fake_embedding: true });
  const first = run({ items: [...filler, ...gap] });
  assert.match(first.section, /Also waiting: 1 operator gap\.$/);
  assert.deepEqual(run({ items: gap, now: NOW + HOUR }).printed, ["gap-embedder"]);
});

test("ended scoped memories: one weekly line, singular or plural, dated by its since", () => {
  const since = Date.UTC(2026, 11, 5, 23, 30);
  const one = endedScopeAttention({ scopedEnded: { count: 1, keys: ["test_policy"] }, since });
  assert.deepEqual(one, [
    {
      slot: 6,
      key: "scoped-ended",
      line: '1 session or branch note ended since 5 Dec ("test_policy"); offer to apply one everywhere with loom_op memory.apply_everywhere.',
      noun: ["ended session or branch note", "ended session or branch notes"],
      count: 1,
      weekly: true,
    },
  ]);
  const many = endedScopeAttention({ scopedEnded: { count: 3, keys: [] }, since });
  assert.equal(
    many[0].line,
    "3 session or branch notes ended since 5 Dec; offer to apply one everywhere with loom_op memory.apply_everywhere.",
  );
  // None ended, an older server's answer without the field, or a count that is no count.
  for (const scopedEnded of [{ count: 0, keys: [] }, null, undefined, { count: "many" }, { count: 1.5 }]) {
    assert.deepEqual(endedScopeAttention({ scopedEnded, since }), [], JSON.stringify(scopedEnded));
  }
});

test("the ended line names the keys that fit its cap, quoted, and keeps the offer", () => {
  const since = Date.UTC(2026, 11, 5);
  const keys = ["deploy_url_this_branch", "skip_e2e_tests", "a_third_key_that_does_not_fit"];
  const [item] = endedScopeAttention({ scopedEnded: { count: 3, keys }, since });
  assert.equal(
    item.line,
    '3 session or branch notes ended since 5 Dec ("deploy_url_this_branch", "skip_e2e_tests"); offer to apply one everywhere with loom_op memory.apply_everywhere.',
  );
  assert.ok(tokensOf(item.line) <= MAX_LINE_TOKENS);
  // A key too long for the line names none; one with a quote or a comma reads whole.
  const long = endedScopeAttention({ scopedEnded: { count: 1, keys: ["k".repeat(80)] }, since });
  assert.ok(long[0].line.startsWith("1 session or branch note ended since 5 Dec; offer"));
  const odd = endedScopeAttention({ scopedEnded: { count: 1, keys: ['a, "b"'] }, since });
  assert.ok(odd[0].line.includes('("a, \\"b\\""); offer'), odd[0].line);
});

test("the ended item's weekly marker says when it was last shown", (t) => {
  const where = dirs(t);
  const run = composer(where);
  assert.equal(weeklyShownAt("scoped-ended", { scopeKey: SCOPE, durable: where.durable }), 0);
  const items = endedScopeAttention({ scopedEnded: { count: 2 }, since: NOW - WEEK_MS });
  assert.deepEqual(run({ items }).printed, ["scoped-ended"]);
  assert.equal(weeklyShownAt("scoped-ended", { scopeKey: SCOPE, durable: where.durable }), NOW);
  assert.equal(weeklyShownAt("scoped-ended", { scopeKey: "other", durable: where.durable }), 0);
  assert.equal(run({ items, now: NOW + HOUR }).section, "", "weekly");
});

test("gap weekly: one unavailable line naming the operator's setting, none for a fake LLM", (t) => {
  const extraction = serverGaps({ extraction_queue_enabled: false, fake_embedding: true });
  assert.equal(extraction.length, 1);
  assert.equal(
    extraction[0].line,
    "unavailable: session search over extracted turns — the server's extraction worker is off; " +
      "the Loom operator sets LOOM_EXTRACTION_QUEUE_ENABLED=true",
  );
  assert.equal(
    serverGaps({ fake_embedding: true })[0].line,
    "unavailable: session search by meaning — the server has no embedder that embeds by meaning; " +
      "the Loom operator fixes the embedder problem `loom doctor` names",
  );
  for (const body of [{ fake_llm: true, extraction_queue_enabled: true }, {}, null]) {
    assert.deepEqual(serverGaps(body), [], JSON.stringify(body));
  }
  const run = composer(dirs(t));
  assert.deepEqual(run({ items: extraction }).printed, ["gap-extraction"]);
  assert.equal(run({ items: extraction, now: NOW + 24 * HOUR }).section, "");
  assert.deepEqual(run({ items: extraction, now: NOW + WEEK_MS }).printed, ["gap-extraction"]);
  assert.equal(gapLine("f", "c", "x"), "unavailable: f — c; x");
  assert.equal(partialLine("f", "c", "x"), "partial: f — c; x");
});

test("sessionSearchGaps lists every gap, the extraction worker's first, and serverGaps keeps that one", () => {
  const both = { extraction_queue_enabled: false, fake_embedding: true };
  const gaps = sessionSearchGaps(both);
  assert.deepEqual(
    gaps.map((gap) => gap.key),
    ["gap-extraction", "gap-embedder"],
  );
  assert.equal(gaps[1].line, serverGaps({ fake_embedding: true })[0].line);
  assert.deepEqual(serverGaps(both), [{ slot: 6, ...gaps[0], noun: ["operator gap", "operator gaps"], weekly: true }]);
  for (const body of [{ fake_llm: true, extraction_queue_enabled: true, fake_embedding: false }, {}, null]) {
    assert.deepEqual(sessionSearchGaps(body), [], JSON.stringify(body));
  }
});

test("one operator gap per section: the first slot-6 line prints, a second is counted and not marked", (t) => {
  const where = dirs(t);
  const run = composer(where);
  const [extraction] = serverGaps({ extraction_queue_enabled: false });
  const outOfDate = {
    slot: 6,
    key: "out-of-date-gap:repo:pr-history-off",
    line: gapLine(
      "out-of-date checks",
      "PR history is off",
      "the Loom operator sets LOOM_CODE_PR_HISTORY_ENABLED=true",
    ),
    noun: ["operator gap", "operator gaps"],
    weekly: true,
  };
  const both = [extraction, outOfDate];
  const first = run({ items: both });
  assert.deepEqual(sectionLines(first.section), [extraction.line, "Also waiting: 1 operator gap."]);
  assert.deepEqual(first.printed, ["gap-extraction"]);
  const shownAt = (key) => weeklyShownAt(key, { scopeKey: SCOPE, durable: where.durable });
  assert.deepEqual([shownAt(extraction.key), shownAt(outOfDate.key)], [NOW, 0]);
  // At the next start the first gap is weekly, so the second takes the line.
  const next = run({ items: both, now: NOW + HOUR });
  assert.deepEqual(sectionLines(next.section), [outOfDate.line]);
  assert.deepEqual(next.printed, [outOfDate.key]);
});

test("one notice per start: the lowest priority number; the other waits for a later start", (t) => {
  const run = composer(dirs(t));
  const notices = [
    { priority: 4, key: "review", text: "Review.", state: { count: 2 } },
    { priority: 2, key: "token", text: "Token.", once: true },
  ];
  const first = run({ notices, systemMessage: true });
  assert.deepEqual([first.notice, first.noticeKey, first.section], ["Token.", "token", ""]);
  const second = run({ notices, systemMessage: true, now: NOW + HOUR });
  assert.deepEqual([second.notice, second.noticeKey], ["Review.", "review"]);
  assert.equal(run({ notices, systemMessage: true, now: NOW + 2 * HOUR }).notice, "");
});

test("a person's text is a priority 3 notice, below a priority 2 one", (t) => {
  const run = composer(dirs(t));
  const items = [item(4, "plan", { person: "Your plan waits." })];
  assert.equal(run({ items, notices: [{ priority: 2, key: "token", text: "Token.", once: true }] }).notice, "");
  const out = run({ items, systemMessage: true, now: NOW + HOUR });
  assert.deepEqual([out.notice, out.noticeKey], ["Your plan waits.", "plan"]);
});

test("the review throttle: an unchanged backlog waits a day, a changed count does not", (t) => {
  const where = dirs(t);
  const run = composer(where);
  const review = (count) => conflictsAttention({ count, serverUrl: "https://loom.example", namespace: "team" }).notices;
  assert.match(run({ notices: review(4), systemMessage: true }).notice, /4 conflicted rows/);
  assert.equal(run({ notices: review(4), systemMessage: true, now: NOW + 1 }).notice, "");
  assert.match(run({ notices: review(5), systemMessage: true, now: NOW + 2 }).notice, /5 conflicted rows/);
  const later = NOW + 2 + NOTICE_INTERVAL_MS;
  assert.match(run({ notices: review(5), systemMessage: true, now: later }).notice, /5 conflicted rows/);
  // The throttle's marker keeps the review notice's shape, in the tmp dir.
  const [marker] = fs.readdirSync(where.tmp).filter((name) => name.startsWith("loom-attention-notice-"));
  assert.deepEqual(JSON.parse(fs.readFileSync(path.join(where.tmp, marker), "utf8")), {
    count: 5,
    notified_at: later,
  });
});

test("a count back at zero starts over: conflicts that return are told at once", (t) => {
  const where = dirs(t);
  const run = composer(where);
  const conflicts = conflictsAttention({ count: 3, serverUrl: "https://loom.example", namespace: "team" });
  const first = run({ ...conflicts, systemMessage: true });
  assert.deepEqual([first.printed, first.noticeKey], [["conflicts"], "conflicts"]);
  resetShown(SCOPE, "conflicts", where);
  const back = run({ ...conflicts, systemMessage: true, now: NOW + HOUR });
  assert.deepEqual([back.printed, back.noticeKey], [["conflicts"], "conflicts"]);
});

test("once markers are durable: a cleared tmp dir does not show a once notice again", (t) => {
  const where = dirs(t);
  const run = composer(where);
  const notices = [{ priority: 2, key: "token", text: "Token.", once: true }];
  assert.equal(run({ notices, systemMessage: true }).notice, "Token.");
  fs.rmSync(where.tmp, { recursive: true });
  fs.mkdirSync(where.tmp);
  assert.equal(run({ notices, systemMessage: true, now: NOW + WEEK_MS }).notice, "");
  assert.equal(fs.readdirSync(where.durable).length, 1);
  if (process.platform !== "win32") assert.equal(fs.statSync(where.durable).mode & 0o777, 0o700);
  assert.equal(durableStateDir({ HOME: "/home/a" }), path.join("/home/a", ".loom", "state"));
});

test("a versioned once notice shows again only for a greater version", (t) => {
  const run = composer(dirs(t));
  const at = (version, now) =>
    run({ notices: [{ priority: 1, key: "x8", text: `v${version}`, once: true, version }], systemMessage: true, now })
      .notice;
  assert.equal(at(5, NOW), "v5");
  assert.equal(at(5, NOW + 1), "");
  assert.equal(at(0, NOW + 2), "", "a lower version never shows again");
  assert.equal(at(7, NOW + 3), "v7");
});

test("switches notice shows once per version", (t) => {
  const where = dirs(t);
  const run = composer(where);
  const shown = (notice, scopeKey = SCOPE) => run({ notices: [notice], systemMessage: true, scopeKey }).notice;
  assert.equal(SWITCHES_NOTICE.priority, 4);
  // A machine that showed version 1 shows version 2 once.
  assert.equal(shown({ ...SWITCHES_NOTICE, version: 1 }), SWITCHES_NOTICE.text);
  assert.equal(
    shown(SWITCHES_NOTICE),
    "Keep what was just agreed: loom: save. Name the work a session belongs to: loom: work <name>. Keep the rest of a session out of Loom: loom: off-record.",
  );
  assert.equal(shown(SWITCHES_NOTICE), "");
  assert.equal(shown({ ...SWITCHES_NOTICE, version: 1 }), "", "an older version never shows again");
  // One notice for the machine: another server, org or namespace does not show it again.
  assert.equal(shown(SWITCHES_NOTICE, "https://other.example|o|n"), "");
  assert.equal(shown({ ...SWITCHES_NOTICE, version: 3 }), SWITCHES_NOTICE.text);
  assert.equal(shown({ ...SWITCHES_NOTICE, version: 3 }), "");
  // Any notice due before it goes first; it waits for a start with none.
  const first = run({
    notices: [
      { priority: 2, key: "token", text: "Token.", once: true },
      { ...SWITCHES_NOTICE, version: 4 },
    ],
  });
  assert.equal(first.noticeKey, "token");
  assert.equal(
    run({ notices: [{ ...SWITCHES_NOTICE, version: 4 }], systemMessage: true }).notice,
    SWITCHES_NOTICE.text,
  );
});

test("always notice shows at every start", (t) => {
  const where = dirs(t);
  const run = composer(where);
  for (let i = 0; i < 3; i++) {
    assert.equal(
      run({ notices: [START_LOST_NOTICE], systemMessage: true, now: NOW + i }).notice,
      START_LOST_NOTICE.text,
    );
  }
  assert.deepEqual(fs.existsSync(where.durable) ? fs.readdirSync(where.durable) : [], [], "no marker");
  assert.deepEqual(fs.readdirSync(where.tmp), []);
});

test("Codex shows the notice as the section's first line, within its 3 lines and 150 tokens", (t) => {
  const run = composer(dirs(t));
  const text = wordsOf(68);
  const items = ["a", "b", "c"].map((key) => item(1, key, { line: wordsOf(30) }));
  const out = run({ items, notices: [{ priority: 1, key: "x8", text, once: true }] });
  const lines = sectionLines(out.section);
  assert.equal(lines[0], `Tell the user once: ${text}`, "exempt from the line cap");
  assert.equal(out.notice, "");
  assert.equal(out.noticeKey, "x8");
  assert.ok(tokensOf(out.section) <= MAX_TOKENS, `${tokensOf(out.section)} tokens`);
  // The notice line is one of the 3: the third item waits.
  assert.equal(lines.filter((line) => line.startsWith("abc")).length, MAX_LINES - 1);
  assert.deepEqual(out.printed, ["a", "b"]);
  assert.equal(lines.at(-1), "Also waiting: 1 thing.");
});

test("codex conflicts notice yields to slot 1: a notice that would crowd out its first item waits unmarked", (t) => {
  const trailer = wordsOf(63);
  const slotOne = item(1, "a", { line: wordsOf(36), trailer });
  const conflictsIn = (namespace) => conflictsAttention({ count: 8, serverUrl: "https://loom.example", namespace });
  const noticeMarkers = (where) =>
    fs.readdirSync(where.tmp).filter((name) => name.startsWith("loom-attention-notice-"));
  // With the header, the slot-1 item and its trailer, the notice of a 24-character
  // namespace comes to 152 tokens, and that of "team" to 147.
  const long = conflictsIn("a-namespace-of-24-chars-");
  const short = conflictsIn("team");
  const together = ({ notices }) =>
    tokensOf([HEADER, `Tell the user once: ${notices[0].text}`, slotOne.line, trailer].join("\n"));
  assert.deepEqual([together(long), together(short)], [152, 147]);

  const where = dirs(t);
  const run = composer(where);
  const yielded = run({ items: [slotOne, ...long.items], notices: long.notices });
  assert.deepEqual(sectionLines(yielded.section), [slotOne.line, trailer, "Also waiting: 8 conflicting memories."]);
  assert.deepEqual([yielded.printed, yielded.noticeKey, yielded.notice], [["a"], "", ""]);
  assert.deepEqual(noticeMarkers(where), [], "no throttle marker");
  // Unmarked, it is due at the next start that has room for it.
  assert.equal(run({ notices: long.notices, now: NOW + HOUR }).noticeKey, "conflicts");

  const room = dirs(t);
  const shown = composer(room)({ items: [slotOne, ...short.items], notices: short.notices });
  assert.deepEqual(sectionLines(shown.section), [
    `Tell the user once: ${short.notices[0].text}`,
    slotOne.line,
    trailer,
  ]);
  assert.deepEqual([shown.printed, shown.noticeKey], [["a"], "conflicts"]);
  assert.equal(noticeMarkers(room).length, 1);
  assert.ok(tokensOf(shown.section) <= MAX_TOKENS);

  // Under Claude Code the notice takes no line of the section, so it never yields.
  const claude = composer(dirs(t))({ items: [slotOne, ...long.items], notices: long.notices, systemMessage: true });
  assert.deepEqual([claude.noticeKey, claude.printed], ["conflicts", ["a"]]);
});

const NAMESPACE_GET = {
  found: true,
  conversation_logging_enabled: false,
  own: false,
  own_with_personal_token: true,
};
const TOKEN_NOTICE =
  "Loom: this token writes as itself, so in alice it finds only the sessions it wrote. " +
  'Create a "My coding agent" token (Settings → Tokens) and use it here to find all of yours.';

test("personal token notice without record_sessions: shown once while recording is off", (t) => {
  const notices = namespaceNotices(namespaceStateFrom(NAMESPACE_GET), { namespace: "alice" });
  assert.deepEqual(notices, [{ priority: 2, key: "personal-token", once: true, version: 1, text: TOKEN_NOTICE }]);
  assert.ok(tokensOf(TOKEN_NOTICE) <= 50);
  const run = composer(dirs(t));
  assert.equal(run({ notices, systemMessage: true }).notice, TOKEN_NOTICE);
  assert.equal(run({ notices, systemMessage: true, now: NOW + WEEK_MS }).notice, "");
});

test("no personal token notice with recording on, in an own namespace, or for another token", () => {
  for (const change of [
    { conversation_logging_enabled: true },
    { conversation_logging_enabled: undefined },
    { own: true },
    { own_with_personal_token: false },
    { found: false },
  ]) {
    const state = namespaceStateFrom({ ...NAMESPACE_GET, ...change });
    assert.deepEqual(namespaceNotices(state, { namespace: "alice" }), [], JSON.stringify(change));
  }
});

test("personal token notice adds record_sessions and shows again", (t) => {
  const state = namespaceStateFrom(NAMESPACE_GET);
  const plain = namespaceNotices(state, { namespace: "alice" });
  const withOption = namespaceNotices(state, { namespace: "alice", recordSessions: true });
  assert.deepEqual(withOption, [
    {
      priority: 2,
      key: "personal-token",
      once: true,
      version: 2,
      text: `${TOKEN_NOTICE} record_sessions needs it too.`,
    },
  ]);
  assert.ok(tokensOf(withOption[0].text) <= 57);
  const run = composer(dirs(t));
  assert.equal(run({ notices: plain, systemMessage: true }).notice, TOKEN_NOTICE);
  // Turning record_sessions on shows it once more, with its sentence; turning it off never again.
  assert.equal(run({ notices: withOption, systemMessage: true }).notice, withOption[0].text);
  assert.equal(run({ notices: withOption, systemMessage: true }).notice, "");
  assert.equal(run({ notices: plain, systemMessage: true }).notice, "");
});

const RULES_NOTE =
  "This session's Loom token writes as a person (dana@example.com): document protection and " +
  "Agent drafts in team do not hold its writes. Use a coding-agent token (Settings › Tokens) so they apply.";

test("document rules note: a person's token is told once where review would not hold its writes", (t) => {
  const notices = (body) => namespaceNotices(namespaceStateFrom(body), { namespace: "team" });
  const owner = { found: true, own: true, document_rules_note: RULES_NOTE };
  const [notice] = notices(owner);
  assert.deepEqual(notice, { priority: 2, key: "document-rules", once: true, text: `Loom: ${RULES_NOTE}` });
  const run = composer(dirs(t));
  assert.equal(run({ notices: [notice], systemMessage: true }).notice, `Loom: ${RULES_NOTE}`);
  assert.equal(run({ notices: [notice], systemMessage: true }).notice, "");
  // No sentence served (an agent's token, no rules, an older server): no notice.
  for (const body of [
    { found: true, own: true, document_rules_note: "" },
    { found: true, own: true },
  ]) {
    assert.deepEqual(notices(body), [], JSON.stringify(body));
  }
});

const SHARED_RECORDING = {
  found: true,
  conversation_logging_enabled: true,
  conversation_logging_set_at: 1_800_000_000_000,
  own: false,
  own_with_personal_token: false,
};
const X8 =
  "Loom: team now records everyone's coding sessions (prompts and text replies, secrets removed), " +
  "and its members can search them. Delete one of yours: Conversations → the session → " +
  "Delete my session. Older sessions may need an admin of team to delete them.";

test("x8 notice: a shared namespace recording everyone tells each member once per turn-on", (t) => {
  const notices = (body) => namespaceNotices(namespaceStateFrom(body), { namespace: "team" });
  const [x8] = notices(SHARED_RECORDING);
  assert.deepEqual(x8, { priority: 1, key: "x8-delete", once: true, version: 1_800_000_000_000, text: X8 });
  assert.ok(tokensOf(X8) <= 70, `${tokensOf(X8)} tokens`);
  // Recording since before the change time was stored: the same text without "now".
  const [old] = notices({ ...SHARED_RECORDING, conversation_logging_set_at: 0 });
  assert.equal(old.text, X8.replace("team now records", "team records"));
  assert.equal(old.version, 0);
  const run = composer(dirs(t));
  assert.equal(run({ notices: [old], systemMessage: true }).notice, old.text);
  assert.equal(run({ notices: [old], systemMessage: true }).notice, "");
  // A turn-on stamps a greater change time and tells them again; a lower one never does.
  assert.equal(run({ notices: [x8], systemMessage: true }).notice, X8);
  assert.equal(run({ notices: [x8], systemMessage: true }).notice, "");
  assert.equal(run({ notices: [old], systemMessage: true }).notice, "");
});

test("no x8 notice in an own namespace, with recording off, for a personal-token case or from an older server", () => {
  for (const change of [
    { own: true },
    { conversation_logging_enabled: false },
    { own_with_personal_token: true },
    { own: undefined },
    { found: false },
  ]) {
    const state = namespaceStateFrom({ ...SHARED_RECORDING, ...change });
    assert.deepEqual(
      namespaceNotices(state, { namespace: "team" }).filter((n) => n.key === "x8-delete"),
      [],
      JSON.stringify(change),
    );
  }
});

const SCOPE_NOTICE =
  "Loom: record_sessions turns recording on only in a namespace you own; team's recording is set by its admin.";

test("record_sessions scope notice: once in a shared namespace, never in an own one", (t) => {
  const shared = { found: true, conversation_logging_enabled: false, own: false, own_with_personal_token: false };
  const notices = (body, recordSessions = true) =>
    namespaceNotices(namespaceStateFrom(body), { namespace: "team", recordSessions });
  assert.deepEqual(notices(shared), [{ priority: 2, key: "record-sessions-scope", once: true, text: SCOPE_NOTICE }]);
  assert.deepEqual(notices(shared, false), []);
  // Own, a token a personal token would make own (its own notice says so), or an older server.
  for (const change of [{ own: true }, { own_with_personal_token: true }, { own: undefined }]) {
    const keys = notices({ ...shared, ...change }).map((n) => n.key);
    assert.ok(!keys.includes("record-sessions-scope"), JSON.stringify(change));
  }
  // With recording on too, the x8 notice comes first and the scope notice at the next start.
  const both = notices({ ...SHARED_RECORDING });
  assert.deepEqual(
    both.map((n) => n.key),
    ["x8-delete", "record-sessions-scope"],
  );
  const run = composer(dirs(t));
  assert.equal(run({ notices: both, systemMessage: true }).noticeKey, "x8-delete");
  assert.equal(run({ notices: both, systemMessage: true }).noticeKey, "record-sessions-scope");
  assert.equal(run({ notices: both, systemMessage: true }).noticeKey, "");
});

test("dueNotice picks as compose does, and writes no marker", (t) => {
  const where = dirs(t);
  const run = composer(where);
  const due = (notices, now = NOW) => dueNotice(notices, { scopeKey: SCOPE, now, ...where })?.key ?? "";
  const markers = () =>
    [where.tmp, where.durable].flatMap((dir) => (fs.existsSync(dir) ? fs.readdirSync(dir) : [])).length;
  const recording = namespaceNotices(namespaceStateFrom(SHARED_RECORDING), { namespace: "team", recordSessions: true });
  const conflicts = conflictsAttention({ count: 3, serverUrl: "https://loom.example", namespace: "team" }).notices;
  const notices = [...conflicts, ...recording];
  // The x8 notice, then the scope notice, then the conflicts notice, then none.
  for (const [i, key] of ["x8-delete", "record-sessions-scope", "conflicts", ""].entries()) {
    const now = NOW + i;
    const before = markers();
    assert.equal(due(notices, now), key);
    assert.equal(due(notices, now), key, "asking twice gives the same answer");
    assert.equal(markers(), before, "dueNotice writes no marker");
    assert.equal(run({ notices, systemMessage: true, now }).noticeKey, key);
  }
  assert.equal(dueNotice([], { scopeKey: SCOPE, ...where }), null);
});

test("no notice without own: an older server answers neither ownership field", () => {
  const older = { found: true, conversation_logging_enabled: false };
  assert.deepEqual(namespaceStateFrom(older), {
    on: false,
    own: false,
    ownKnown: false,
    ownWithPersonalToken: false,
    setAt: 0,
    neverSet: false,
    documentRulesNote: "",
  });
  for (const recordSessions of [false, true]) {
    for (const on of [false, true]) {
      const state = namespaceStateFrom({ ...older, conversation_logging_enabled: on });
      assert.deepEqual(namespaceNotices(state, { namespace: "alice", recordSessions }), []);
    }
  }
  assert.deepEqual(namespaceNotices(null, { namespace: "alice" }), []);
});

test("the attention question is asked once a session", (t) => {
  const { tmp } = dirs(t);
  assert.equal(questionAsked("s1", { tmp }), false);
  assert.equal(markQuestionAsked("s1", { tmp }), true);
  assert.equal(questionAsked("s1", { tmp }), true);
  assert.equal(questionAsked("s2", { tmp }), false);
});
