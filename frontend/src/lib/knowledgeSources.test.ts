import { describe, expect, it } from "vitest";
import {
  BLANK_SYNC,
  statusBadge,
  TIP_LINE_STATUSES,
  absentHeldLine,
  absentHeldSourcesWords,
  acceptAbsentDescription,
  acceptAbsentOnly,
  acceptAbsentTitle,
  accessRuleWords,
  burstMax,
  CAPABILITY_ROWS,
  capabilityWord,
  copiesWords,
  copiesWithheld,
  outsideBound,
  withheldSourcesWords,
  copiesExpired,
  commentsChoice,
  DEFAULT_INCLUDE,
  detailsHidden,
  credentialLabel,
  cutLine,
  durationWords,
  emptyAssignmentDraft,
  emptySourceForm,
  evidenceWords,
  excludedWords,
  exclusionRefusal,
  exclusionsUnreadable,
  folderIds,
  formFollowStore,
  hasExclusionList,
  INCLUDE_OPTIONS,
  kindLabel,
  databaseIds,
  meetingIds,
  missingScopeLine,
  pageIds,
  participantsUnavailableLine,
  turnTimesLine,
  RECORDING_LINKS_HELP,
  probeCount,
  projectIds,
  removedForGoodMessage,
  retiredMessage,
  rpsOf,
  rpsWords,
  sourceAddBody,
  sourceFormFingerprint,
  sourceFormProblems,
  sourceNameProblem,
  sourceOfTags,
  notImported,
  sourceActions,
  syncBadge,
  syncCounts,
  syncRequestWords,
  toggleInclude,
  unconvertedDetail,
  workerModeWords,
  type KnowledgeSourceSync,
  type SourceCaller,
  type SourceForm,
  effectiveRetentionLine,
  keptWithoutRetention,
  noRetentionLabel,
  pendingChangeLine,
  previewDeletes,
  previewSentences,
  retentionClause,
  retentionDaysProblem,
  retentionSavedToast,
  retentionSentence,
  retentionSummary,
  retireRetentionLines,
  waitingLine,
  DEPENDENCY_WORDS,
} from "./knowledgeSources";
import { listTimeTitle } from "./format";

function sync(over: Partial<KnowledgeSourceSync> = {}): KnowledgeSourceSync {
  return {
    requested_at: "",
    last_synced_at: "",
    status: "",
    documents_seen: 0,
    changed: 0,
    removed: 0,
    unconverted: 0,
    unconverted_reasons: {},
    skipped: 0,
    error: "",
    ...over,
  };
}

function idConfig(form: SourceForm) {
  const body = sourceAddBody("o", "code-x", form, true);
  if (!("config" in body)) throw new Error("Expected the ID form to send config");
  return body.config;
}

const FOLDER = "1AbCdEfGhIjKlMnOp";

describe("syncBadge", () => {
  it("names each state with its tone", () => {
    expect(syncBadge(sync())).toMatchObject({ text: "Never synced", tone: "muted" });
    expect(syncBadge(sync({ status: "ok" }))).toMatchObject({ text: "Synced", tone: "ok" });
    expect(syncBadge(sync({ status: "rate_limited" }))).toMatchObject({ tone: "warn" });
    expect(syncBadge(sync({ status: "credential_invalid" }))).toMatchObject({ tone: "danger" });
    expect(syncBadge(sync({ status: "failed", error: "http_403" })).tip).toContain("http_403");
  });

  it("asks a refused crawl to be checked before its key is replaced", () => {
    const tip = syncBadge(sync({ status: "credential_invalid" }), "crawl").tip;
    expect(tip).toContain("Check the source and its delegation");
    expect(tip).toContain("knowledge.source.rotate");
  });

  it("names a revoked token with when its copies are deleted", () => {
    const revoked = sync({
      status: "credential_revoked",
      revoked_since: "2026-12-13T10:00:00+00:00",
      revoked_purge_at: "2026-12-23T10:00:00+00:00",
    });
    const before = Date.parse("2026-12-20T00:00:00Z");
    expect(syncBadge(revoked, undefined, 0, "", before)).toEqual({
      text: "Credential revoked",
      tone: "danger",
      tip: "Slack revoked this source's token on Dec 13, 2026, 10:00 UTC. Rotate it before Dec 23, 2026, 10:00 UTC, or Loom deletes the source's copies then.",
    });
    // Past the deletion time a rotation no longer saves the copies.
    const after = Date.parse("2026-12-23T10:00:00Z");
    expect(syncBadge(revoked, undefined, 0, "", after).tip).toBe(
      "Slack revoked this source's token on Dec 13, 2026, 10:00 UTC. Loom has been deleting the source's copies since Dec 23, 2026, 10:00 UTC; rotate it to read the source again.",
    );
    // An older server answers the status without the times.
    expect(syncBadge(sync({ status: "credential_revoked" })).tip).toBe(
      "Slack revoked this source's token. Rotate it, or Loom deletes the source's copies.",
    );
  });

  it("directs retired Meet sources to Google Drive without suggesting credential rotation", () => {
    expect(syncBadge(sync({ status: "provider_removed" }))).toEqual({
      text: "Meet sync retired",
      tone: "warn",
      tip: "Add a Google Drive source for Meet transcripts and notes. Existing documents stay unless you ask to delete them.",
    });
  });

  it("reads an ok turn cut short as incomplete, one with another note as synced with a note", () => {
    const cut = sync({ status: "ok", error: "pass bound reached", cut_reason: "documents" });
    expect(syncBadge(cut)).toEqual({
      text: "Incomplete",
      tone: "warn",
      tip: "Stopped at the per-pass document limit; continues at the next sync pass.",
    });
    // A turn that left no note is still incomplete when the server names a bound.
    expect(syncBadge(sync({ status: "ok", cut_reason: "reader_bound" })).text).toBe("Incomplete");
    expect(syncBadge(sync({ status: "ok", error: "item 2: http_404" }))).toMatchObject({
      text: "Synced with a note",
      tone: "warn",
    });
    expect(syncBadge(sync({ status: "no_transcript" }))).toMatchObject({ text: "no_transcript", tone: "warn" });
  });

  it("each word has its sentence", () => {
    const line = (cut_reason: string) => cutLine(sync({ status: "ok", cut_reason }));
    expect(line("documents")).toBe("Stopped at the per-pass document limit; continues at the next sync pass.");
    expect(line("time")).toBe("Stopped at the per-pass time limit; continues at the next sync pass.");
    expect(line("rate_limited")).toBe("Stopped by the source's rate limit; continues at the next sync pass.");
    expect(line("reader_bound")).toBe(
      "Stopped at the reader's own limit before the end of the listing; continues at the next sync pass.",
    );
    // A cut absence check waits the source's interval, and the next turn lists it again.
    const unchecked = sync({ status: "ok", cut_reason: "absence_check" });
    expect(cutLine({ ...unchecked, next_due_at: "2026-03-01T12:30:00+00:00" }, "worker")).toBe(
      "Ran out of time before it checked which documents the listing no longer names; lists the source again at Mar 1, 2026, 12:30 UTC.",
    );
    expect(cutLine(unchecked, "worker")).toBe(
      "Ran out of time before it checked which documents the listing no longer names; lists the source again at its worker's next turn.",
    );
    // A word a later server sends is shown as it is.
    expect(line("quota")).toBe("Stopped early (quota); continues at the next sync pass.");
    expect(cutLine(sync({ status: "ok" }))).toBe("");
    expect(cutLine(sync({ status: "ok", cut_reason: "" }))).toBe("");
    // The three continuations: the end of a rate limit's back-off, an assigned source
    // cut any other way, any other source.
    const limited = sync({ status: "failed", cut_reason: "rate_limited", next_due_at: "2026-03-01T12:30:00+00:00" });
    expect(cutLine(limited, "worker")).toBe("Stopped by the source's rate limit; continues at Mar 1, 2026, 12:30 UTC.");
    const partial = sync({ status: "importing", cut_reason: "reader_bound" });
    // A partial listing is due at once, so the server answers the time of the list call:
    // that is no time the turn goes on at.
    expect(cutLine({ ...partial, next_due_at: "2026-03-01T12:30:00+00:00" }, "worker")).toBe(
      "Stopped at the reader's own limit before the end of the listing; continues at its worker's next turn.",
    );
    expect(cutLine(partial, "worker")).toBe(
      "Stopped at the reader's own limit before the end of the listing; continues at its worker's next turn.",
    );
    expect(cutLine(partial, "shared")).toBe(
      "Stopped at the reader's own limit before the end of the listing; continues at the next sync pass.",
    );
  });

  it("reads a turn that sent nothing while the budget store did not answer as waiting, never the code", () => {
    const waiting = sync({ status: "upstream_budget_unavailable", error: "upstream_budget_unavailable" });
    expect(syncBadge(waiting)).toEqual({
      text: "Waiting to sync",
      tone: "warn",
      tip: "Loom could not check the upstream's rate limit, so it sent nothing; the next pass tries again.",
    });
  });

  // Fails when a held turn reads as failed, or the badge names the code instead of the
  // dependency and the next try.
  it("reads a turn a dependency outage held as waiting for that dependency, with its next try", () => {
    const until = "2026-01-01T00:05:00Z";
    const held = sync({
      status: "dependency_hold",
      dependency_hold: { dependency: "embedder", since: "2026-01-01T00:00:00Z", until, backoff_s: 300 },
    });
    expect(syncBadge(held)).toEqual({
      text: "Waiting for the embedding model",
      tone: "warn",
      tip: `Nothing is charged to the items; the next try is at ${listTimeTitle(until)}.`,
    });
    expect(syncBadge(sync({ status: "dependency_hold" }))).toEqual({
      text: "Waiting for a dependency",
      tone: "warn",
      tip: "Nothing is charged to the items; the next try is at the next pass.",
    });
    expect(Object.keys(DEPENDENCY_WORDS)).toEqual(["embedder", "extractor", "store", "upstream"]);
  });

  // Fails when a turned-off upstream reads as a raw code or a plain failure, or loses the
  // admin action the server sent.
  it("reads an upstream whose API is turned off with what an admin does", () => {
    const action = "Ask an admin of the upstream account to turn the API back on.";
    const off = sync({
      status: "upstream_disabled",
      error: "the upstream API is turned off (accessnotconfigured)",
      disabled: { reason: "accessnotconfigured", action, at: "2026-01-01T00:00:00Z" },
    });
    expect(syncBadge(off)).toEqual({ text: "Upstream API turned off", tone: "danger", tip: action });
    expect(syncBadge(sync({ status: "upstream_disabled" }))).toEqual({
      text: "Upstream API turned off",
      tone: "danger",
      tip: "An admin of the upstream account must turn the API back on.",
    });
    expect(TIP_LINE_STATUSES.has("upstream_disabled")).toBe(true);
  });

  // Fails when a source a passing check released reads as never synced.
  it("reads a blank status as a requested sync once the source has synced", () => {
    expect(syncBadge(sync({ last_synced_at: "2026-01-01T00:00:00Z" }))).toMatchObject({
      text: "Sync requested",
      tone: "muted",
    });
    expect(syncBadge(sync())).toMatchObject({ text: "Never synced", tone: "muted" });
  });

  it("words a bare status the way a whole sync block with it reads", () => {
    expect(statusBadge("failed")).toEqual(syncBadge(sync({ status: "failed" })));
    expect(statusBadge("failed")).toEqual(syncBadge({ ...BLANK_SYNC, status: "failed" }));
  });

  it("no text of the error decides the badge", () => {
    for (const error of ["pass bound reached", "listing: incomplete search", "listing: an item listed nothing"]) {
      expect(syncBadge(sync({ status: "ok", error }))).toEqual({
        text: "Synced with a note",
        tone: "warn",
        tip: `The last sync noted: ${error}.`,
      });
    }
  });

  it("says what stopped a turn on the statuses that keep their badge", () => {
    const partial = sync({ status: "importing", cut_reason: "reader_bound" });
    expect(syncBadge(partial, "worker")).toEqual({
      text: "Importing",
      tone: "muted",
      tip: "Stopped at the reader's own limit before the end of the listing; continues at its worker's next turn.",
    });
    expect(syncBadge(sync({ status: "rate_limited", error: "rate_limited" }))).toEqual({
      text: "Rate limited",
      tone: "warn",
      tip: "Stopped by the source's rate limit; continues at the next sync pass.",
    });
    // Any kind's budget pause is the time the next request goes out while it is ahead.
    const paused = sync({ status: "rate_limited", error: "rate_limited", paused_until: "2026-03-01T12:30:00+00:00" });
    expect(syncBadge(paused, "shared", 0, "", Date.parse("2026-03-01T12:00:00Z")).tip).toBe(
      "Stopped by the source's rate limit; continues at Mar 1, 2026, 12:30 UTC.",
    );
    expect(syncBadge(paused, "shared", 0, "", Date.parse("2026-03-01T13:00:00Z")).tip).toBe(
      "Stopped by the source's rate limit; continues at the next sync pass.",
    );
    // An older server's answer for a chat source names its back-off in next_due_at alone: a
    // past one is never shown as the time the source goes on.
    const older = sync({ status: "rate_limited", error: "rate_limited", next_due_at: "2026-03-01T12:30:00+00:00" });
    expect(syncBadge(older, "shared", 0, "", Date.parse("2026-03-01T13:00:00Z")).tip).toBe(
      "Stopped by the source's rate limit; continues at the next sync pass.",
    );
    const limited = sync({
      status: "failed",
      reason: "rate_limited",
      cut_reason: "rate_limited",
      next_due_at: "2026-03-01T12:30:00+00:00",
    });
    // A failed turn says why it failed and when it is retried, whatever cut it carries.
    expect(syncBadge(limited, "worker")).toEqual({
      text: "Sync failed",
      tone: "danger",
      tip: "The source limited how often Loom may ask. Retried by itself, next at Mar 1, 2026, 12:30 UTC.",
    });
    const failed = sync({ status: "failed", reason: "timeout", cut_reason: "reader_bound" });
    expect(syncBadge(failed, "worker").tip).toBe("The source took too long to answer. Retried by itself.");
  });

  // An assigned source's statuses: each says who acts next, and calls an MCP server
  // "the connection".
  it.each([
    ["importing", "", "Importing", "muted", "First import in progress."],
    ["needs_reconnect", "", "Needs reconnecting", "warn", "Reconnect the account where it was connected."],
    ["blocked", "server_off", "Blocked", "warn", "The connection was turned off for this agent."],
    [
      "blocked",
      "mapping_changed",
      "Blocked",
      "warn",
      "The connection's tools changed or are no longer allowed: check the connection's tool policy, then approve the mapping again.",
    ],
    ["blocked", "tool_not_allowed", "Blocked", "warn", "This connection is not allowed for this agent."],
    ["blocked", "quota_gone", "Blocked", "warn", "Not synced. Reason: quota_gone."],
    ["revoked", "", "Access withdrawn", "danger", "Access was withdrawn at the provider."],
  ] as const)("shows an assigned source that is %s (%s) as %s", (status, reason, text, tone, tip) => {
    expect(syncBadge(sync({ status, reason }), "worker")).toEqual({ text, tone, tip });
    expect(tip).not.toMatch(/server/i);
  });

  it("says an assigned source's failure is retried, and when", () => {
    const failed = sync({ status: "failed", reason: "upstream_unavailable", next_due_at: "2026-03-01T12:30:00+00:00" });
    expect(syncBadge(failed, "worker")).toEqual({
      text: "Sync failed",
      tone: "danger",
      tip: "The source did not answer. Retried by itself, next at Mar 1, 2026, 12:30 UTC.",
    });
    expect(syncBadge(sync({ status: "failed", reason: "timeout" }), "worker").tip).toBe(
      "The source took too long to answer. Retried by itself.",
    );
  });

  // Fails when a failed turn's row says only that it is retried, when a reason reads as
  // another's sentence, or when a reason of a later server (or one that names an object
  // member) is dropped or worded as a known one.
  it("each failed reason has its sentence, and an unknown one is shown as sent", () => {
    const sentences = [
      ["rate_limited", "The source limited how often Loom may ask."],
      ["upstream_unavailable", "The source did not answer."],
      ["timeout", "The source took too long to answer."],
      ["protocol", "The source answered in a form Loom could not read."],
      ["internal", "Loom failed while it synced."],
      ["quota_gone", "The sync failed (quota_gone)."],
      ["toString", "The sync failed (toString)."],
    ] as const;
    for (const [reason, sentence] of sentences) {
      const failed = sync({ status: "failed", reason });
      expect(syncBadge(failed, "worker")).toEqual({
        text: "Sync failed",
        tone: "danger",
        tip: `${sentence} Retried by itself.`,
      });
      expect(syncBadge({ ...failed, next_due_at: "2026-03-01T12:30:00+00:00" }, "worker").tip).toBe(
        `${sentence} Retried by itself, next at Mar 1, 2026, 12:30 UTC.`,
      );
    }
    // A failed turn of any other kind of source carries no reason and keeps its tip.
    expect(syncBadge(sync({ status: "failed" })).tip).toBe("The last sync failed.");
  });

  it("keeps a source at one of Loom's limits synced, and counts what was not imported", () => {
    const capped = sync({ status: "ok", unconverted: 3, unconverted_reasons: { over_cap: 2, over_budget: 1 } });
    expect(notImported(capped, 2000)).toEqual([
      "2 documents not imported: the source is at its limit of 2000.",
      "1 document not imported: the model gateway refused its embedding call for this namespace.",
    ]);
    expect(syncBadge(capped, "worker", 2000)).toEqual({
      text: "Synced with a note",
      tone: "warn",
      tip: "2 documents not imported: the source is at its limit of 2000. 1 document not imported: the model gateway refused its embedding call for this namespace.",
    });
    expect(notImported(sync({ status: "ok", unconverted_reasons: { too_large: 4 } }), 2000)).toEqual([]);
  });

  // Fails when the line names a budget as the cause of a refusal of the model gateway,
  // which also refuses an identity it does not allow, or counts one document in the plural.
  it("documents the model gateway refused are counted in the singular and the plural", () => {
    const refused = (over_budget: number) => notImported(sync({ status: "ok", unconverted_reasons: { over_budget } }));
    expect(refused(1)).toEqual([
      "1 document not imported: the model gateway refused its embedding call for this namespace.",
    ]);
    expect(refused(7)).toEqual([
      "7 documents not imported: the model gateway refused their embedding call for this namespace.",
    ]);
  });

  it("says an assigned source's copies were removed until a turn ends after it", () => {
    const created = "2026-03-01 09:00:00";
    const gone = sync({
      status: "needs_reconnect",
      last_synced_at: "2026-03-02T09:00:00+00:00",
      verified_at: "2026-03-02T09:00:00+00:00",
      copies_expired_at: "2026-03-09T09:20:00+00:00",
    });
    expect(copiesExpired(gone, created)).toBe(
      "Copies removed: the connection was not checked for 7 days. They are imported again at the next sync.",
    );
    // Never verified: counted from the source's creation. A short bound reads in hours.
    expect(copiesExpired({ ...gone, verified_at: "", last_synced_at: "" }, created)).toContain("for 8 days.");
    expect(copiesExpired({ ...gone, copies_expired_at: "2026-03-02T10:05:00+00:00" }, created)).toContain(
      "for 1 hour.",
    );
    // A turn that ended after the removal imported again; a source never expired says nothing.
    expect(copiesExpired({ ...gone, last_synced_at: "2026-03-09T09:40:00+00:00" }, created)).toBe("");
    expect(copiesExpired(sync({ status: "ok", verified_at: "2026-03-02T09:00:00+00:00" }), created)).toBe("");
  });

  // A source verified on March 2 under a 36-hour withhold bound and a seven-day age bound,
  // read on March 4: withheld since the evening of March 3, deleted on March 9.
  const CREATED = "2026-03-01 09:00:00";
  const NOW = Date.parse("2026-03-04T12:00:00Z");
  const WITHHELD = sync({
    status: "ok",
    verified_at: "2026-03-02T09:00:00+00:00",
    copies_withheld_at: "2026-03-03T21:00:00+00:00",
    copies_delete_at: "2026-03-09T09:00:00+00:00",
    copies_withheld: 42,
  });

  // Fails when the row of a withheld source does not say how many copies, since when and
  // until when, or counts a source nobody ever verified from anything but its creation.
  it("a withheld source's line gives the count, the last verified time and the deletion date", () => {
    expect(copiesWithheld(WITHHELD, CREATED, NOW)).toBe(
      "42 copies withheld: not verified since Mar 2, 2026, 09:00 UTC. Deleted on Mar 9, 2026, 09:00 UTC unless the worker verifies them.",
    );
    expect(copiesWithheld({ ...WITHHELD, verified_at: "" }, CREATED, NOW)).toContain(
      "not verified since Mar 1, 2026, 09:00 UTC.",
    );
  });

  it("one copy is singular and an absent count names none", () => {
    expect(copiesWithheld({ ...WITHHELD, copies_withheld: 1 }, CREATED, NOW)).toMatch(/^1 copy withheld: /);
    for (const copies_withheld of [null, undefined])
      expect(copiesWithheld({ ...WITHHELD, copies_withheld }, CREATED, NOW)).toMatch(
        /^Copies withheld: not verified since Mar 2, 2026, 09:00 UTC\. Deleted on /,
      );
  });

  // Fails when a row says copies are withheld of a source that holds none, that is still
  // served, whose copies are already deleted, or whose server sent no times.
  it("a count of zero and a passed deletion time give no line", () => {
    expect(copiesWithheld({ ...WITHHELD, copies_withheld: 0 }, CREATED, NOW)).toBe("");
    const at = (time: string) => copiesWithheld(WITHHELD, CREATED, Date.parse(time));
    // Exactly at the withhold time the copies are still served; exactly at the deletion
    // time they are still withheld.
    expect(at("2026-03-03T21:00:00Z")).toBe("");
    expect(at("2026-03-03T21:00:01Z")).not.toBe("");
    expect(at("2026-03-09T09:00:00Z")).not.toBe("");
    expect(at("2026-03-09T09:00:01Z")).toBe("");
    expect(copiesWithheld(sync({ status: "ok", copies_withheld: 3 }), CREATED, NOW)).toBe("");
    expect(copiesWithheld({ ...WITHHELD, copies_delete_at: "soon" }, CREATED, NOW)).toBe("");
  });

  // Fails when a source whose last turn ended ok reads "Synced" while its copies are
  // withheld, or when a status that names its own remedy loses its badge to the withheld one.
  it("the badge reads Copies withheld only over a status that asks for nobody", () => {
    const line = copiesWithheld(WITHHELD, CREATED, NOW);
    for (const status of ["ok", "importing", ""])
      expect(syncBadge({ ...WITHHELD, status }, "worker", 0, line)).toEqual({
        text: "Copies withheld",
        tone: "warn",
        tip: line,
      });
    const kept = ["needs_reconnect", "blocked", "revoked", "failed"].map(
      (status) => syncBadge({ ...WITHHELD, status }, "worker", 0, line).text,
    );
    expect(kept).toEqual(["Needs reconnecting", "Blocked", "Access withdrawn", "Sync failed"]);
    expect(syncBadge(WITHHELD, "worker", 0, "").text).toBe("Synced");
  });

  it("the toggle's words count the sources with withheld copies", () => {
    const counts = { expired_sources_week: 0, silent_sources: 0 };
    expect(withheldSourcesWords({ ...counts, withheld_sources: 1 })).toBe("1 source has withheld copies");
    expect(withheldSourcesWords({ ...counts, withheld_sources: 3 })).toBe("3 sources have withheld copies");
    for (const none of [{ ...counts, withheld_sources: 0 }, counts, null, undefined])
      expect(withheldSourcesWords(none)).toBe("");
  });
});

describe("a held retirement", () => {
  const KEPT =
    "Loom kept them, because a listing that drops this many at once is not trusted. They stay searchable until a full sync lists them again or someone accepts the loss.";
  const HELD = sync({ status: "ok", absent_held: 12, copies: 40, last_full_at: "2026-03-01T12:30:00+00:00" });

  // Fails when a held source's line leaves out how many copies are held, of how many,
  // that they stay searchable, or what releases them.
  it("a held retirement's line counts the held of the copies", () => {
    expect(absentHeldLine(HELD)).toBe(`12 of 40 documents are no longer listed at the source. ${KEPT}`);
  });

  // Fails when a line without the source's size reads "12 of 0" or "12 of undefined".
  it("without copies it names the held alone", () => {
    for (const copies of [0, undefined])
      expect(absentHeldLine({ ...HELD, copies })).toBe(`12 documents are no longer listed at the source. ${KEPT}`);
  });

  it("one held document is singular", () => {
    const kept =
      "Loom kept it, because a listing that drops this many at once is not trusted. It stays searchable until a full sync lists it again or someone accepts the loss.";
    expect(absentHeldLine({ ...HELD, absent_held: 1 })).toBe(
      `1 of 40 documents is no longer listed at the source. ${kept}`,
    );
    expect(absentHeldLine({ ...HELD, absent_held: 1, copies: 0 })).toBe(
      `1 document is no longer listed at the source. ${kept}`,
    );
  });

  // Fails when a source that holds nothing, or one a server a release behind lists, says
  // a retirement is held.
  it("nothing held gives no line", () => {
    expect(absentHeldLine({ ...HELD, absent_held: 0 })).toBe("");
    expect(absentHeldLine(sync({ status: "ok", copies: 40 }))).toBe("");
    expect(absentHeldLine({ ...HELD, absent_held: -1 })).toBe("");
  });

  // Fails when a held source whose turn ended ok reads "Synced", or when the held badge
  // hides a state that names its own remedy.
  it("a held retirement takes the place of Synced and of no other badge", () => {
    const line = absentHeldLine(HELD);
    expect(syncBadge(HELD, "worker")).toEqual({ text: "Retirement held", tone: "warn", tip: line });
    expect(syncBadge({ ...HELD, status: "failed", reason: "timeout" }, "worker").text).toBe("Sync failed");
    const capped = { ...HELD, unconverted_reasons: { over_cap: 2 } };
    expect(syncBadge(capped, "worker", 2000).text).toBe("Synced with a note");
    expect(syncBadge({ ...HELD, error: "item 2: http_404" }, "worker").text).toBe("Synced with a note");
    expect(syncBadge({ ...HELD, cut_reason: "documents" }, "worker").text).toBe("Incomplete");
    expect(syncBadge(HELD, "worker", 0, "42 copies withheld").text).toBe("Copies withheld");
    expect(syncBadge({ ...HELD, status: "importing" }, "worker").text).toBe("Importing");
    // A source that holds nothing keeps its badge.
    expect(syncBadge({ ...HELD, absent_held: 0 }, "worker").text).toBe("Synced");
  });

  // Fails when the Sources toggle counts an entry whose row draws no held line (a source
  // worker's registration, a shared source), or misses one that does.
  it("the toggle's words count the sources that hold a retirement", () => {
    const assigned = { kind: "mcp", worker_subject: "sa:fleet:scout", managed_by: "sa:host-control", sync: HELD };
    const registration = { ...assigned, worker_subject: "", managed_by: "" };
    const shared = { ...assigned, kind: "gdrive" };
    const settled = { ...assigned, sync: { ...HELD, absent_held: 0 } };
    const older = { ...assigned, sync: sync({ status: "ok" }) };
    expect(absentHeldSourcesWords([])).toBe("");
    expect(absentHeldSourcesWords([settled, older, registration, shared])).toBe("");
    expect(absentHeldSourcesWords([assigned, settled, registration, shared])).toBe("1 holds a retirement");
    expect(absentHeldSourcesWords([assigned, older, assigned])).toBe("2 hold a retirement");
  });

  // Fails when the confirm counts one document in the plural, or reads "of its 0 documents"
  // for a server that sent no size.
  it("the dialog counts one document, and names the held alone without copies", () => {
    const does =
      "Accepting requests a full sync that retires every copy the source no longer lists. Retired copies leave search. If the source lists a document again, a later sync imports it again.";
    expect(acceptAbsentTitle(HELD)).toBe("Accept the loss of 12 documents?");
    expect(acceptAbsentTitle({ absent_held: 1 })).toBe("Accept the loss of 1 document?");
    expect(acceptAbsentDescription("notes", { absent_held: 12 })).toBe(
      `The last full listing of notes no longer names 12 documents. ${does}`,
    );
    expect(acceptAbsentDescription("notes", { absent_held: 1, copies: 0 })).toBe(
      `The last full listing of notes no longer names 1 document. ${does}`,
    );
  });
});

describe("syncCounts", () => {
  it("says nothing before a first turn, then only the counts that are not zero past the first two", () => {
    expect(syncCounts(sync())).toBe("");
    expect(syncCounts(sync({ status: "ok", documents_seen: 1 }))).toBe("1 document listed · 0 written");
    expect(
      syncCounts(sync({ status: "ok", documents_seen: 40, changed: 3, removed: 1, unconverted: 2, skipped: 1 })),
    ).toBe("40 documents listed · 3 written · 1 retired · 2 not converted · 1 skipped");
  });

  it("explains the unconverted reasons, most first, keeping unknown ones as written", () => {
    expect(unconvertedDetail({ too_large: 1, no_extractor: 2, http_404: 1 })).toBe(
      "file type not readable: 2; http_404: 1; over the size limit: 1",
    );
  });

  it("the counts name the files a suite holds", () => {
    const turn = { status: "ok", documents_seen: 40, changed: 3, unconverted: 2 };
    expect(syncCounts(sync({ ...turn, checks_held_total: 2 }))).toBe(
      "40 documents listed · 3 written · 2 not converted · 2 held by a suite",
    );
    // None held, and a server that sends no such field: the counts as they were.
    const plain = "40 documents listed · 3 written · 2 not converted";
    expect(syncCounts(sync({ ...turn, checks_held: [], checks_held_total: 0 }))).toBe(plain);
    expect(syncCounts(sync(turn))).toBe(plain);
  });

  it("the counts name the secrets a turn masked or held and the documents it refused", () => {
    const turn = { status: "ok", documents_seen: 4, changed: 3 };
    expect(syncCounts(sync({ ...turn, secrets_masked: 2, secrets_held: 1, documents_refused: 1 }))).toBe(
      "4 documents listed · 3 written · 2 secrets masked · 1 secret held · 1 refused for a secret",
    );
    expect(syncCounts(sync({ ...turn, secrets_masked: 0 }))).toBe("4 documents listed · 3 written");
  });

  it("a suite's refusal has words in the not-converted detail", () => {
    expect(unconvertedDetail({ "write_refused:CHECKS_REQUIRED": 2, "write_refused:LOCKED": 1 })).toBe(
      "held by a required suite: 2; write_refused:LOCKED: 1",
    );
  });

  it("a field profile's refusal has words in the not-converted detail", () => {
    expect(unconvertedDetail({ profile_refused: 2, too_large: 1 })).toBe(
      "refused by the field profile: 2; over the size limit: 1",
    );
  });
});

describe("the add form", () => {
  it("takes folder ids or links, one per line or comma-separated, without duplicates", () => {
    expect(folderIds(`${FOLDER}\nhttps://example.com/drive/folders/${FOLDER}?usp=sharing, 2ZyXwVuTsRqPoNm`)).toEqual([
      FOLDER,
      "2ZyXwVuTsRqPoNm",
    ]);
  });

  it("lists every problem until the form can be checked", () => {
    expect(sourceFormProblems(emptySourceForm())).toHaveLength(3);
    const ok = { ...emptySourceForm(), name: " Design-Docs ", folders: FOLDER, credential: "{}" };
    expect(sourceFormProblems(ok)).toEqual([]);
    expect(sourceFormProblems({ ...ok, folders: "short" })).toEqual(["Not a folder id: short."]);
    expect(sourceFormProblems({ ...ok, include: [] })).toEqual(["Pick at least one file kind."]);
  });

  // Fails when a dialog that names a source takes a name the server refuses, or refuses one
  // the server takes once it is trimmed and lower-cased.
  it("a source's name follows the server's rule as it is sent", () => {
    const rule = "Name: 2-32 lower-case letters, digits, - or _, starting with a letter.";
    for (const name of ["wiki", " Design-Docs ", "a1", `a${"b".repeat(31)}`, "tide_tables"])
      expect(sourceNameProblem(name)).toBe("");
    for (const name of ["", "a", "1wiki", "-wiki", "tide tables", "wiki.docs", `a${"b".repeat(32)}`])
      expect(sourceNameProblem(name)).toBe(rule);
    expect(sourceFormProblems(emptySourceForm())).toContain(rule);
  });

  it("sends the normalised name and the config, and fingerprints what the check read", () => {
    const f = { ...emptySourceForm(), name: " Design-Docs ", folders: FOLDER, credential: " {} " };
    expect(sourceAddBody("o", "code-x", f, true)).toEqual({
      org: "o",
      namespace: "code-x",
      name: "design-docs",
      kind: "gdrive",
      config: { folder_ids: [FOLDER], include: ["docs", "slides", "pdf", "pptx"] },
      credential: "{}",
      dry_run: true,
    });
    expect(sourceFormFingerprint(f)).toBe(sourceFormFingerprint({ ...f, name: "design-docs" }));
    expect(sourceFormFingerprint(f)).not.toBe(sourceFormFingerprint({ ...f, credential: "{ }" }));
  });

  it("counts a probe, a lower bound when there are more", () => {
    expect(probeCount({ documents: 1, more: false, sample: [] })).toBe("1 document");
    expect(probeCount({ documents: 1000, more: true, sample: [] })).toBe("1000+ documents");
  });
});

const PROJECT = "0f8b2c4e-1a2b-4c3d-8e9f-0123456789ab";
const PAGE = "1a2b3c4d5e6f708192a3b4c5d6e7f809";
const DATABASE = "abcdefabcdefabcdefabcdefabcdef01";

describe("the add form's other kinds", () => {
  const named = { ...emptySourceForm(), name: "notes", credential: "k" };

  it("sends a project tracker's project ids, lower-cased", () => {
    const f = { ...named, kind: "linear" as const, projects: `${PROJECT.toUpperCase()}\n${PROJECT}` };
    expect(sourceFormProblems(f)).toEqual([]);
    expect(sourceAddBody("o", "code-x", f, true)).toEqual({
      org: "o",
      namespace: "code-x",
      name: "notes",
      kind: "linear",
      config: { project_ids: [PROJECT] },
      credential: "k",
      dry_run: true,
    });
    // A project id is lower-cased; anything else, such as a pasted link, is named as typed.
    const link = "https://tracker.example/Team/project/Roadmap-3f2a";
    expect(projectIds(`${PROJECT.toUpperCase()} ${link}`)).toEqual([PROJECT, link]);
    expect(sourceFormProblems({ ...f, projects: link })).toEqual([`Not a project id (a UUID): ${link}.`]);
    expect(sourceFormProblems({ ...f, projects: "" })).toEqual(["Add at least one project."]);
    expect(sourceFormProblems({ ...f, projects: "my-project" })).toEqual(["Not a project id (a UUID): my-project."]);
    expect(sourceFormProblems({ ...f, credential: "" })).toEqual(["Paste the read-only API key."]);
  });

  it("sends a page store's page and database ids, from ids with or without dashes or from links", () => {
    const dashed = `${PAGE.slice(0, 8)}-${PAGE.slice(8, 12)}-${PAGE.slice(12, 16)}-${PAGE.slice(16, 20)}-${PAGE.slice(20)}`;
    expect(pageIds(`${dashed}, https://pages.example/team/Design-Notes-${PAGE}`)).toEqual([PAGE]);
    // A link with no title, and one to a block on the page.
    expect(pageIds(`https://pages.example/${PAGE}?pvs=4`)).toEqual([PAGE]);
    expect(pageIds(`https://pages.example/team/Design-Notes-${PAGE}#${DATABASE}`)).toEqual([PAGE]);
    // A database link's view id (`?v=`) is not the database's id; under Databases it
    // gives the database, under Pages it is named as a database link.
    const dbLink = `https://pages.example/team/${DATABASE}?v=${PAGE}`;
    expect(databaseIds(dbLink)).toEqual([DATABASE]);
    expect(pageIds(dbLink)).toEqual([dbLink]);
    expect(sourceFormProblems({ ...named, kind: "notion", pages: dbLink })).toEqual([
      `Paste a database link under Databases: ${dbLink}.`,
    ]);
    // A peek link opens a page of the database: the page is its `p=`.
    const VIEW = "0123456789abcdef0123456789abcdef";
    const peekLink = `https://pages.example/team/${DATABASE}?v=${VIEW}&p=${PAGE}&pm=s`;
    expect(pageIds(peekLink)).toEqual([PAGE]);
    // A row's peek link on its parent page (a `p=`, no `v=`) is a page: under Pages it
    // gives the row, under Databases it is named, never read as the parent page.
    const rowLink = `https://pages.example/team/Parent-${DATABASE}?p=${PAGE}&pm=s`;
    expect(pageIds(rowLink)).toEqual([PAGE]);
    expect(databaseIds(rowLink)).toEqual([rowLink]);
    expect(sourceFormProblems({ ...named, kind: "notion", databases: rowLink })).toEqual([
      `Paste a page link under Pages: ${rowLink}.`,
    ]);
    // A mistyped page in a peek link is named, never read as the database.
    const badPeek = `https://pages.example/team/${DATABASE}?v=${VIEW}&p=${PAGE}0&pm=s`;
    expect(pageIds(badPeek)).toEqual([badPeek]);
    // In the databases field the same link is its database.
    expect(databaseIds(peekLink)).toEqual([DATABASE]);
    expect(idConfig({ ...emptySourceForm(), kind: "notion", databases: peekLink })).toEqual({
      page_ids: [],
      database_ids: [DATABASE],
    });
    // Kept as typed, so the problem names it: an id one digit long is not cut to 32.
    expect(pageIds(`${PAGE}0`)).toEqual([`${PAGE}0`]);
    // A link whose id is mistyped one digit long is not cut to another id.
    expect(pageIds(`https://pages.example/team/Home-${PAGE}0`)).toEqual([`https://pages.example/team/Home-${PAGE}0`]);
    expect(pageIds(`https://pages.example/team/${PAGE}0`)).toEqual([`https://pages.example/team/${PAGE}0`]);
    const f = { ...named, kind: "notion" as const, pages: PAGE, databases: DATABASE.toUpperCase() };
    expect(sourceFormProblems(f)).toEqual([]);
    expect(idConfig(f)).toEqual({ page_ids: [PAGE], database_ids: [DATABASE] });
    expect(idConfig({ ...f, databases: "" })).toEqual({
      page_ids: [PAGE],
      database_ids: [],
    });
    expect(sourceFormProblems({ ...f, pages: "", databases: "" })).toEqual(["Add at least one page or database."]);
    expect(sourceFormProblems({ ...f, pages: "home" })).toEqual(["Not an id (32 hex digits): home."]);
    const many = Array.from({ length: 11 }, (_, i) => i.toString(16).padStart(32, "0"));
    expect(
      sourceFormProblems({
        ...f,
        pages: many.join("\n"),
        databases: many.map((id) => id.replace(/^0/, "f")).join("\n"),
      }),
    ).toEqual(["At most 20 pages and databases in all."]);
  });

  it("sends Zoom meeting ids and rejects space ids and meeting links", () => {
    const zoom = { ...named, kind: "recording" as const, meetings: "81234567890" };
    expect(sourceFormProblems(zoom)).toEqual([]);
    expect(idConfig(zoom)).toEqual({ provider: "zoom", ids: ["81234567890"] });
    expect(sourceFormProblems({ ...zoom, meetings: "abc-DEF_1" })).toEqual([
      "Not a meeting id (9-12 digits): abc-DEF_1.",
    ]);
    expect(meetingIds("spaces/x")).toEqual(["spaces/x"]);
    expect(sourceFormProblems({ ...zoom, meetings: "spaces/81234567890" })).toEqual([
      "Not a meeting id (9-12 digits): spaces/81234567890.",
    ]);
    // A meeting id as it is shown, with spaces; one per line or comma-separated.
    expect(meetingIds("812 3456 7890\n 912 3456 7890 , 81234567890\n\n")).toEqual(["81234567890", "91234567890"]);
    expect(sourceFormProblems({ ...zoom, meetings: "812 3456 7890" })).toEqual([]);
    // A link is no id: it is named, not parsed.
    expect(sourceFormProblems({ ...zoom, meetings: "https://meet.example/j/81234567890" })).toEqual([
      "Not a meeting id (9-12 digits): https://meet.example/j/81234567890.",
    ]);
    expect(meetingIds("a b")).toEqual(["a b"]);
    // Two ids on one line are named as typed, not joined into one long number.
    expect(sourceFormProblems({ ...zoom, meetings: "812 3456 7890 912 3456 7890" })).toEqual([
      "Put one meeting id per line, or comma-separated: 812 3456 7890 912 3456 7890.",
    ]);
    // One spaced id a digit too long is not two ids.
    expect(sourceFormProblems({ ...zoom, meetings: "812 3456 789012" })).toEqual([
      "Not a meeting id (9-12 digits): 812 3456 789012.",
    ]);
    // Anything else is named as typed, spaces and all.
    expect(sourceFormProblems({ ...zoom, meetings: "Meeting ID: 812 3456 7890" })).toEqual([
      "Not a meeting id (9-12 digits): Meeting ID: 812 3456 7890.",
    ]);
    expect(sourceFormProblems({ ...zoom, meetings: "8123 4567" })).toEqual([
      "Not a meeting id (9-12 digits): 81234567.",
    ]);
    expect(sourceFormProblems({ ...zoom, meetings: "" })).toEqual(["Add at least one meeting id."]);
  });

  it("sends a Zoom source's recording links, on for a new source, and no other kind's", () => {
    expect(emptySourceForm().recordingLinks).toBe(true);
    const zoom = { ...named, kind: "recording" as const, meetings: "81234567890" };
    expect(sourceAddBody("o", "code-x", zoom, false)).toMatchObject({ recording_links: true });
    expect(sourceAddBody("o", "code-x", { ...zoom, recordingLinks: false }, false)).toMatchObject({
      recording_links: false,
    });
    expect(sourceAddBody("o", "code-x", { ...named, folders: FOLDER }, false)).not.toHaveProperty("recording_links");
    // The switch is not what the check read: changing it keeps the check.
    expect(sourceFormFingerprint(zoom)).toBe(sourceFormFingerprint({ ...zoom, recordingLinks: false }));
  });

  it("words a Zoom credential without the participants scope", () => {
    const scope = "meeting:read:list_past_participants:admin";
    expect(missingScopeLine({ participants: "unavailable", missing_scope: scope })).toBe(
      `Without ${scope}, meetings are stored with no participants.`,
    );
    expect(participantsUnavailableLine(scope)).toBe(
      `Participants: unavailable. Add the scope ${scope} to the Zoom app and rotate the credential.`,
    );
    expect(RECORDING_LINKS_HELP).toContain(
      "People outside your Zoom account may be asked for the recording's passcode.",
    );
    expect(RECORDING_LINKS_HELP).toContain("The link opens the recording at its start.");
  });

  it("sends only the chosen kind's config, so switching kinds keeps the other kinds' ids out of the body", () => {
    const f = { ...named, folders: FOLDER, projects: PROJECT };
    expect(idConfig(f)).toEqual({
      folder_ids: [FOLDER],
      include: ["docs", "slides", "pdf", "pptx"],
    });
    expect(idConfig({ ...f, kind: "linear" })).toEqual({ project_ids: [PROJECT] });
    expect(sourceFormFingerprint(f)).not.toBe(sourceFormFingerprint({ ...f, kind: "linear" }));
  });
});

describe("toggleInclude", () => {
  it("keeps the options' order, so unticking and ticking again gives the same list", () => {
    const defaults = emptySourceForm().include;
    expect(defaults).not.toContain("docx");
    const without = toggleInclude(defaults, "docs");
    expect(without).toEqual(["slides", "pdf", "pptx"]);
    expect(toggleInclude(without, "docs")).toEqual(defaults);
    expect(toggleInclude(["pptx"], "pdf")).toEqual(["pdf", "pptx"]);
    expect(toggleInclude(["docx"], "pdf")).toEqual(["pdf", "docx"]);
    expect(toggleInclude(["html", "docs"], "sheets")).toEqual(["docs", "sheets", "html"]);
  });

  // A kind the form cannot offer is one a folder can never be set to read; one the
  // defaults gain would start pulling files an older form's sources leave out.
  it("offers every file kind the server reads, and the defaults stay the server's", () => {
    expect(INCLUDE_OPTIONS.map((o) => [o.value, o.label])).toEqual([
      ["docs", "Documents"],
      ["slides", "Presentations"],
      ["pdf", "PDF files"],
      ["pptx", ".pptx decks"],
      ["docx", ".docx documents"],
      ["sheets", "Spreadsheets"],
      ["xlsx", ".xlsx workbooks"],
      ["md", "Markdown files"],
      ["txt", "Text files"],
      ["csv", "CSV files"],
      ["html", "HTML files"],
    ]);
    expect(DEFAULT_INCLUDE).toEqual(["docs", "slides", "pdf", "pptx"]);
  });
});

describe("the comments choice", () => {
  const drive = { ...emptySourceForm(), name: "decks", folders: FOLDER, credential: "{}" };

  it("is sent on a shared Drive add only when ticked, beside the author tags", () => {
    expect(sourceAddBody("o", "n", drive, false)).not.toHaveProperty("kind_options");
    expect(sourceAddBody("o", "n", { ...drive, comments: true }, false)).toMatchObject({
      kind_options: { include_comments: true },
    });
    expect(sourceAddBody("o", "n", { ...drive, comments: true, authorTags: "off" }, false)).toMatchObject({
      kind_options: { author_tags: false, include_comments: true },
    });
    const connected = sourceAddBody("o", "n", { ...drive, comments: true, credentialMode: "connected" }, false);
    expect(connected).not.toHaveProperty("kind_options");
    const notion = sourceAddBody("o", "n", { ...drive, comments: true, kind: "notion", pages: PAGE }, false);
    expect(notion).not.toHaveProperty("kind_options");
    // The check does not read it: ticking keeps the check.
    expect(sourceFormFingerprint({ ...drive, comments: true })).toBe(sourceFormFingerprint(drive));
  });

  it("is answered only for a Drive source whose server states it", () => {
    expect(commentsChoice({ kind: "gdrive", kind_options: { author_tags: null, include_comments: true } })).toBe(true);
    expect(commentsChoice({ kind: "gdrive", kind_options: { include_comments: false } })).toBe(false);
    expect(commentsChoice({ kind: "gdrive", kind_options: { author_tags: null } })).toBeNull();
    expect(commentsChoice({ kind: "gdrive", kind_options: null })).toBeNull();
    expect(commentsChoice({ kind: "slack", kind_options: { include_comments: null } })).toBeNull();
  });
});

describe("retiredMessage", () => {
  it("says the documents stay, and that mirrored copies wait while sync is off", () => {
    expect(retiredMessage("d", 5, true, "namespace")).toBe("Retired d; its documents stay");
    expect(retiredMessage("d", 0, false, "mirrored")).toBe(
      "Retired d; its mirrored copies are queued for retirement once sync is on for this deployment",
    );
  });
});

describe("removedForGoodMessage", () => {
  // Fails when a mirrored source's withheld count is shown, or what the worker still
  // removes reads as done.
  it("says what is removed and withholds a mirror's count", () => {
    const out = { name: "d", documents_pending: 0 };
    expect(removedForGoodMessage("d", out)).toBe("Retired d; its documents are removed for good");
    expect(removedForGoodMessage("d", { ...out, documents_pending: 1 })).toBe(
      "Retired d; 1 document is still being removed for good",
    );
    expect(removedForGoodMessage("d", { ...out, documents_pending: 4 })).toBe(
      "Retired d; 4 documents are still being removed for good",
    );
    expect(removedForGoodMessage("d", { ...out, documents_withheld: true })).toBe(
      "Retired d; its copies are being removed for good",
    );
  });
});

describe("kind words", () => {
  it("names each served kind and its credential, and an unknown one by its wire name", () => {
    expect(kindLabel("gdrive")).toBe("Google Drive");
    expect(kindLabel("linear")).toBe("Linear");
    expect(kindLabel("notion")).toBe("Notion");
    expect(kindLabel("recording")).toBe("meeting transcripts");
    expect(kindLabel("other")).toBe("other");
    expect(credentialLabel("linear")).toMatch(/^Read-only API key/);
    expect(credentialLabel("notion")).toMatch(/^Integration token/);
    expect(credentialLabel("recording")).toMatch(/^Read-only credential/);
    expect(credentialLabel("other")).toMatch(/^Credential/);
  });
});

describe("connected source requests", () => {
  it("sends the selected links and own-account mode, without any credential or unrelated ID config", () => {
    const first = "https://drive.google.com/file/d/selected-file/view";
    const second = "https://docs.google.com/document/d/selected-doc/edit";
    const f: SourceForm = {
      ...emptySourceForm(),
      name: "selected",
      credentialMode: "connected",
      inputMode: "links",
      links: `${first}\n${second}\n${first}`,
      credential: "must-never-leave",
      folders: "unselected-folder",
    };
    expect(sourceFormProblems(f)).toEqual([]);
    const body = sourceAddBody("o", "col-library", f, true);
    expect(body).toEqual({
      org: "o",
      namespace: "col-library",
      name: "selected",
      kind: "gdrive",
      credential_mode: "connected",
      links: [first, second],
      include: ["docs", "slides", "pdf", "pptx"],
      dry_run: true,
    });
    expect(body).not.toHaveProperty("credential");
    expect(body).not.toHaveProperty("config");
    expect(sourceFormFingerprint(f)).not.toBe(sourceFormFingerprint({ ...f, links: second }));
    expect(sourceFormFingerprint(f)).not.toBe(sourceFormFingerprint({ ...f, credentialMode: "shared" }));
  });

  it("bounds content selection and leaves unsupported link resolution to Check", () => {
    const f: SourceForm = {
      ...emptySourceForm(),
      name: "selected",
      kind: "linear",
      credentialMode: "connected",
      inputMode: "links",
      links: "",
    };
    expect(sourceFormProblems(f)).toContain("Paste at least one content link.");
    expect(sourceFormProblems({ ...f, links: "http://linear.app/project" })).toContain(
      "Use complete https links, one per line.",
    );
    expect(
      sourceFormProblems({
        ...f,
        links: Array.from({ length: 21 }, (_, n) => `https://linear.app/project/${n}`).join("\n"),
      }),
    ).toContain("Use at most 20 links.");
  });
});

describe("detailsHidden", () => {
  it("reads a non-shared source answered with no items as withheld", () => {
    expect(detailsHidden({ credential_mode: "crawl", items: [] })).toBe(true);
    expect(detailsHidden({ credential_mode: "connected", items: [] })).toBe(true);
    expect(detailsHidden({ credential_mode: "later-mode", items: [] })).toBe(true);
    expect(detailsHidden({ credential_mode: "crawl", items: [{ type: "folder", id: "f" }] })).toBe(false);
    expect(detailsHidden({ credential_mode: "shared", items: [] })).toBe(false);
  });
});

describe("accessRuleWords", () => {
  const NOUNS = ["collection", "namespace", "repository"] as const;
  const TOKEN =
    "An agent's or a service account's token reads as no person: it gets only what the provider shares with anyone.";

  it("words each policy, reason and limit for each noun", () => {
    for (const noun of NOUNS) {
      const policy = (reader_policy: string, reason = "") => accessRuleWords({ reader_policy, reason }, noun);
      expect(policy("collection_wide")).toMatchObject({
        stated: true,
        policy: `Everyone who can see this ${noun} can read the copies. The provider's permissions are not checked.`,
        token: "",
      });
      expect(policy("source_permission_checked")).toMatchObject({
        stated: true,
        policy: `Someone reads a copy only if they can see this ${noun} and the provider's permissions, as Loom last listed them, also admit them.`,
        token: TOKEN,
      });
      expect(policy("owner_only")).toMatchObject({
        stated: true,
        policy: `Only the source's owner reads the copies, whoever can see this ${noun}.`,
        token: TOKEN,
      });
      expect(policy("unavailable", "auth_off")).toMatchObject({
        stated: true,
        policy: "Nobody can read the copies while sign-in is off on this deployment.",
        token: "",
      });
      expect(policy("unavailable", "mirrored_sources_off")).toMatchObject({
        stated: true,
        policy: "Nobody can read the copies: an operator of this deployment has permission-checked sources turned off.",
        token: "",
      });
      for (const reason of ["", "a_later_reason", "toString"]) {
        expect(policy("unavailable", reason)).toMatchObject({
          stated: true,
          policy: "Nobody can read the copies on this deployment for now.",
          token: "",
        });
      }
      // A collection is never called a namespace, nor a namespace a collection.
      for (const code of ["collection_wide", "source_permission_checked", "owner_only"]) {
        for (const other of NOUNS.filter((n) => n !== noun)) expect(policy(code).policy).not.toContain(other);
      }
    }
    const limits = ["groups_not_expanded", "selected_groups_only", "link_shares_not_read", "a_later_limit", "toString"];
    expect(accessRuleWords({ reader_policy: "source_permission_checked", limits }, "collection").limits).toEqual([
      "A file shared only with a group is shown to no one through that group.",
      "Only the groups this source selects, and the groups inside them, count.",
      "A file shared only by link is shown to no one through the link.",
      // Two limits it does not know share one line.
      "This server names a limit this dashboard does not know.",
    ]);
  });

  it("never words a missing, unstated or unknown policy as a known one", () => {
    for (const rule of [undefined, null, { reader_policy: "not_stated" }]) {
      expect(accessRuleWords(rule, "collection")).toEqual({
        stated: false,
        policy: "This server does not say who can read the copies.",
        limits: [],
        token: "",
        bound: "",
        copy: "",
        later: "",
      });
    }
    for (const code of ["", "a_later_policy", "Collection_wide", "toString", "__proto__"]) {
      expect(accessRuleWords({ reader_policy: code, reason: "auth_off" }, "collection")).toMatchObject({
        stated: false,
        policy: "This server states a rule this dashboard does not know.",
        token: "",
      });
    }
  });

  it("words a mirrored source's bound, and the cap that cuts a longer one", () => {
    const words = (permission_lag_bound_s?: number | null, capped?: boolean) =>
      accessRuleWords({ reader_policy: "source_permission_checked", permission_lag_bound_s, capped }, "namespace")
        .bound;
    expect(words(7200)).toBe("Each copy's access list is trusted for 2 hours after the worker read it.");
    expect(words(21_600, true)).toBe(
      "Each copy's access list is trusted for 6 hours after the worker read it: this deployment's cap. The source's own bound is longer and applies again once a platform admin raises the cap.",
    );
    // No bound: a source that is not a mirrored assignment, or a server that does not say.
    expect(words(null)).toBe("");
    expect(words(undefined, true)).toBe("");
  });

  it("says whether a copy is kept and whether later matches are imported only when the server answers", () => {
    const words = (stores_copy?: boolean | null, later_matches?: boolean | null) =>
      accessRuleWords({ reader_policy: "collection_wide", stores_copy, later_matches }, "namespace");
    expect(words(true, true)).toMatchObject({
      copy: "Loom keeps a copy of each document.",
      later: "Documents that match later are imported too.",
    });
    expect(words(false, false)).toMatchObject({
      copy: "Read from the provider when asked; no copy is kept.",
      later: "Only the files selected are imported.",
    });
    expect(words(null, null)).toMatchObject({ copy: "", later: "" });
    expect(words()).toMatchObject({ copy: "", later: "" });
    expect(words(true, null)).toMatchObject({ copy: "Loom keeps a copy of each document.", later: "" });
  });

  it("a live owner-only worker source's sentence does not mention copies", () => {
    for (const noun of NOUNS) {
      const live = accessRuleWords(
        { reader_policy: "owner_only", stores_copy: false, later_matches: false },
        noun,
        true,
      );
      expect(live).toEqual({
        stated: true,
        policy: `Only the source's owner reads it, whoever can see this ${noun}.`,
        limits: [],
        // A worker source has no permission listing for a token to read through.
        token: "",
        bound: "",
        copy: "Read from the provider when asked; no copy is kept.",
        later: "Only the selected resources; nothing is added later.",
      });
      // One that keeps a copy words the copies, as any owner-only source does.
      expect(accessRuleWords({ reader_policy: "owner_only", stores_copy: true }, noun, true)).toMatchObject({
        policy: `Only the source's owner reads the copies, whoever can see this ${noun}.`,
        token: "",
        copy: "Loom keeps a copy of each document.",
      });
    }
    // Without `worker` every sentence is the one any other source reads.
    expect(
      accessRuleWords({ reader_policy: "owner_only", stores_copy: false, later_matches: false }, "collection"),
    ).toMatchObject({
      policy: "Only the source's owner reads the copies, whoever can see this collection.",
      token: TOKEN,
      later: "Only the files selected are imported.",
    });
  });

  it("words team access and each reason a worker source is read by nobody", () => {
    for (const noun of NOUNS) {
      const policy = (reader_policy: string, reason = "") => accessRuleWords({ reader_policy, reason }, noun, true);
      expect(policy("current_team_access")).toMatchObject({
        stated: true,
        policy: `The source's owner reads it, and each member of this ${noun} who links their own account reads it through that account.`,
        token: "",
      });
      expect(policy("unavailable", "worker_copies_off").policy).toBe(
        "Nobody can read this source: an operator of this deployment has stored copies of worker sources turned off.",
      );
      expect(policy("unavailable", "worker_paused").policy).toBe("Nobody can read this source while it is paused.");
      // A live registration keeps no copy for the sentence to name.
      expect(policy("unavailable", "mirrored_sources_off").policy).toBe(
        "Nobody can read this source: an operator of this deployment has permission-checked sources turned off, which a live read also needs.",
      );
      // A reason it does not know keeps the fallback, and a registration that does not
      // decode states no rule.
      expect(policy("unavailable", "a_later_reason").policy).toBe(
        "Nobody can read the copies on this deployment for now.",
      );
      expect(policy("not_stated")).toMatchObject({
        stated: false,
        policy: "This server does not say who can read the copies.",
        later: "",
      });
    }
  });
});

describe("workerModeWords", () => {
  const row = (
    worker: { mode: string; interval_seconds?: number | null } | null | undefined,
    stores_copy: boolean | null = null,
  ) =>
    workerModeWords({
      kind: "mcp",
      // A mode a later server writes is still a string on the wire.
      worker: worker as never,
      access_rule: { reader_policy: "owner_only", stores_copy },
    });

  it("words each mode, its interval and a copy the rule says is kept", () => {
    expect(row({ mode: "live" }, false)).toBe("read live");
    expect(row({ mode: "snapshot" }, true)).toBe("snapshot, copy stored");
    // The copy part is left out when the server does not say.
    expect(row({ mode: "snapshot" })).toBe("snapshot");
    expect(row({ mode: "selected_refresh", interval_seconds: 300 }, true)).toBe(
      "refreshed every 5 minutes, copy stored",
    );
    expect(row({ mode: "selected_refresh", interval_seconds: 86_400 })).toBe("refreshed every 1 day");
  });

  it("names an interval by its largest whole unit", () => {
    const every = (interval_seconds: number) => row({ mode: "selected_refresh", interval_seconds });
    expect(every(3600)).toBe("refreshed every 1 hour");
    expect(every(5400)).toBe("refreshed every 90 minutes");
    expect(every(60)).toBe("refreshed every 1 minute");
    expect(every(301)).toBe("refreshed every 301 seconds");
    // No interval answered: the mode alone.
    expect(row({ mode: "selected_refresh", interval_seconds: null }, true)).toBe("refreshed, copy stored");
  });

  it("prints nothing for a mode it does not know, a row with no registration, or another source", () => {
    expect(row({ mode: "a_later_mode" }, true)).toBe("");
    expect(row(null, true)).toBe("");
    expect(row(undefined, true)).toBe("");
    const worker = { mode: "live" } as const;
    expect(workerModeWords({ kind: "gdrive", worker })).toBe("");
    // An assigned source states who syncs it, not a registration's mode.
    expect(workerModeWords({ kind: "mcp", worker, worker_subject: "sa:fleet:scout", managed_by: "sa:host" })).toBe("");
  });
});

describe("evidenceWords", () => {
  const unowned = (mode: string, code: string | undefined, policy = "source_permission_checked") =>
    evidenceWords({
      credential_mode: mode,
      access_rule: { reader_policy: policy },
      owned_by_caller: false,
      permission_evidence: code,
      // An administrator may be shown no sync time: the words never read it.
      sync: sync({ last_synced_at: "" }),
    });
  const NOT_CURRENT = {
    badge: "Not current",
    text: "Nobody can read these copies now: no current listing of the provider's permissions vouches for them. A sync that completes its listing makes them current.",
  };

  it("evidence words answer for a source no person owns", () => {
    for (const mode of ["shared", "crawl"]) {
      expect(unowned(mode, "fresh")).toEqual({ badge: "", text: "Current." });
      expect(unowned(mode, "stale")).toEqual(NOT_CURRENT);
      expect(unowned(mode, "unknown")).toEqual({
        badge: "",
        text: "Not known. Open the source again in a moment.",
      });
      // A reader who is no administrator, and an older server: no row.
      expect(unowned(mode, "")).toBeNull();
      expect(unowned(mode, undefined)).toBeNull();
      // Only a source whose copies the provider's permissions decide has the state.
      for (const policy of ["collection_wide", "unavailable", "not_stated", "owner_only", ""])
        expect(unowned(mode, "fresh", policy)).toBeNull();
    }
    // A connected source keeps its own answers.
    expect(unowned("connected", "")).toEqual({ badge: "", text: "Shown to the source's owner." });
    expect(unowned("connected", "stale")?.text).toBe(
      "Not listed yet. Nobody can read the copies until the first sync completes.",
    );
    // A mode a later server writes has no row.
    expect(unowned("worker", "fresh")).toBeNull();
  });

  it("an unknown code for an unowned source never reads as current", () => {
    for (const mode of ["shared", "crawl"])
      for (const code of ["a_later_code", "FRESH", "fresh "]) {
        const words = unowned(mode, code);
        expect(words).toEqual({ badge: "", text: "Not known. Open the source again in a moment." });
        expect(words?.text).not.toContain(code.trim());
      }
  });
});

describe("outsideBound", () => {
  // Fails when a flag has another sentence than its own, or the empty word, a missing
  // field or a word of a newer server prints anything.
  it("each flag has its sentence", () => {
    expect(outsideBound({ outside_bound: "withhold" })).toBe(
      "Turns arrive less often than the bound: its copies will be withheld between turns.",
    );
    expect(outsideBound({ outside_bound: "delete" })).toBe(
      "Turns arrive less often than the bound: its copies will be deleted between turns.",
    );
    expect(outsideBound({ outside_bound: "" })).toBe("");
    expect(outsideBound({})).toBe("");
    expect(outsideBound({ outside_bound: "archive" })).toBe("");
  });

  // Fails when the row says turns are too rare and not by how much, prints an uneven
  // figure or a unit past its size ("60 minutes", "48 hours"), or names a gap the server
  // did not measure.
  it("the sentence names the measured gap when the server sends one", () => {
    const withheld = (verified_gap_seconds?: number) =>
      outsideBound({ outside_bound: "withhold", verified_gap_seconds });
    const every = (duration: string) =>
      `Turns arrive about every ${duration}, less often than the bound: its copies will be withheld between turns.`;
    expect(withheld(129_600)).toBe(every("36 hours"));
    expect(withheld(259_200)).toBe(every("3 days"));
    expect(withheld(3600)).toBe(every("1 hour"));
    expect(withheld(90)).toBe(every("2 minutes"));
    expect(withheld(20)).toBe(every("1 minute"));
    // The unit follows the rounded figure.
    expect(withheld(3570)).toBe(every("1 hour"));
    expect(withheld(172_799)).toBe(every("2 days"));
    expect(withheld(3569)).toBe(every("59 minutes"));
    expect(withheld(169_199)).toBe(every("47 hours"));
    expect(outsideBound({ outside_bound: "delete", verified_gap_seconds: 259_200 })).toBe(
      "Turns arrive about every 3 days, less often than the bound: its copies will be deleted between turns.",
    );
    // No figure, or zero: the sentence without one, for both flags.
    for (const verified_gap_seconds of [0, undefined]) {
      expect(withheld(verified_gap_seconds)).toBe(
        "Turns arrive less often than the bound: its copies will be withheld between turns.",
      );
      expect(outsideBound({ outside_bound: "delete", verified_gap_seconds })).toBe(
        "Turns arrive less often than the bound: its copies will be deleted between turns.",
      );
    }
    // A gap alone flags nothing.
    expect(outsideBound({ outside_bound: "", verified_gap_seconds: 259_200 })).toBe("");
  });
});

describe("sourceActions", () => {
  const registered = {
    kind: "mcp",
    worker_subject: "",
    managed_by: "",
    owned_by_caller: false,
    paused: false,
    worker: { mode: "selected_refresh" as const, interval_seconds: 900, resource_count: 2 },
    sync: sync(),
  };
  const assigned = { ...registered, worker: null, worker_subject: "sa:fleet:scout", managed_by: "sa:host-control" };
  const reader: SourceCaller = { subject: "rae", admin: false, writer: false, platformAdmin: false, closed: false };
  const writer = { ...reader, writer: true };
  const admin = { ...writer, admin: true };
  const registrant = { ...writer, subject: "sa:host-control" };
  const platformAdmin = { ...reader, platformAdmin: true };
  const names = (...args: Parameters<typeof sourceActions>) => sourceActions(...args).map((item) => item.action);

  // Fails when a caller is offered an item the server refuses them, or loses one it serves.
  it("the actions offered follow the kind and the caller", () => {
    const owned = { ...registered, owned_by_caller: true };
    // A registration: its owner with the writer role and the place's administrator.
    expect(names(owned, writer)).toEqual(["pause", "sync", "retire"]);
    expect(names(registered, admin)).toEqual(["pause", "sync", "retire"]);
    expect(names({ ...owned, paused: true }, writer)).toEqual(["resume", "sync", "retire"]);
    // A live registration stores nothing to refresh.
    expect(names({ ...owned, worker: { mode: "live" } }, writer)).toEqual(["pause", "retire"]);
    // An owner without the writer role is refused by the server, and so is another writer.
    expect(names(owned, reader)).toEqual([]);
    expect(names(registered, writer)).toEqual([]);
    expect(names(registered, registrant)).toEqual([]);
    expect(names(registered, platformAdmin)).toEqual([]);
    expect(names(registered, reader)).toEqual([]);
    // A worker row the server reads as neither kind carries no `worker` block: the server
    // refuses its pause and its refresh, and removes it.
    expect(names({ ...registered, worker: null }, admin)).toEqual(["retire"]);
    // An assigned source: the subject that assigned it retires it, pauses it with the
    // writer role, and edits and resumes it with the admin role; any writer asks for a
    // sync, and a platform admin retires only.
    expect(names(assigned, registrant)).toEqual(["pause", "sync", "retire"]);
    expect(names({ ...assigned, paused: true }, registrant)).toEqual(["sync", "retire"]);
    expect(names({ ...assigned, paused: true }, { ...registrant, admin: true })).toEqual([
      "edit-assignment",
      "resume",
      "sync",
      "retire",
    ]);
    expect(names(assigned, { ...registrant, writer: false })).toEqual(["retire"]);
    expect(names(assigned, admin)).toEqual(["sync"]);
    expect(names(assigned, writer)).toEqual(["sync"]);
    expect(names(assigned, platformAdmin)).toEqual(["retire"]);
    expect(names(assigned, reader)).toEqual([]);
    // The server's flag decides the owner: an assigned source has none.
    expect(names({ ...assigned, owned_by_caller: true }, writer)).toEqual(["sync"]);
    // A source that is no worker source is not this function's.
    expect(names({ ...registered, kind: "gdrive" }, admin)).toEqual([]);
  });

  // Fails when a place that refuses a pause and a sync still offers them, or drops Retire.
  it("a closed place offers Retire alone", () => {
    const closed = { closed: true };
    expect(names({ ...registered, owned_by_caller: true }, { ...writer, ...closed })).toEqual(["retire"]);
    expect(names(registered, { ...admin, ...closed })).toEqual(["retire"]);
    expect(names(assigned, { ...registrant, ...closed })).toEqual(["retire"]);
    expect(names(assigned, { ...platformAdmin, ...closed })).toEqual(["retire"]);
    expect(names(assigned, { ...writer, ...closed })).toEqual([]);
    expect(names(registered, { ...writer, ...closed })).toEqual([]);
  });

  // Fails when a server that pauses no source is asked to pause or refresh one.
  it("an entry without the paused field offers no pause and no refresh of a registered source", () => {
    const { paused: _paused, ...older } = registered;
    expect(names({ ...older, owned_by_caller: true }, writer)).toEqual(["retire"]);
    expect(names(older, admin)).toEqual(["retire"]);
    // An assigned source keeps the sync any writer could already ask for.
    const { paused: _held, ...olderAssigned } = assigned;
    expect(names(olderAssigned, registrant)).toEqual(["sync", "retire"]);
    expect(names(olderAssigned, writer)).toEqual(["sync"]);
  });

  // Fails when a caller the server would answer `denied` (an administrator who is not the
  // owner, an owner without the writer role) is offered the edit, when an entry of a server
  // that replaces no selection offers it, or when a closed place does.
  it("edit selection is offered to the owner alone, and only when the entry carries the source id", () => {
    const id = "0b9d7c1e-5a55-4a0e-9a53-6f0f4d1f3c11";
    const held = { ...registered, worker: { ...registered.worker, source_id: id } };
    const owned = { ...held, owned_by_caller: true };
    expect(names(owned, writer)).toEqual(["edit-selection", "pause", "sync", "retire"]);
    // A paused registration keeps its flag through a replacement.
    expect(names({ ...owned, paused: true }, writer)).toEqual(["edit-selection", "resume", "sync", "retire"]);
    // The owner who is also the place's administrator.
    expect(names(owned, admin)).toEqual(["edit-selection", "pause", "sync", "retire"]);
    // An administrator who is not the owner manages the source and does not edit it.
    expect(names(held, admin)).toEqual(["pause", "sync", "retire"]);
    expect(names(owned, reader)).toEqual([]);
    expect(names(held, writer)).toEqual([]);
    // No id on the entry: the server that answered replaces no selection.
    expect(names({ ...registered, owned_by_caller: true }, writer)).toEqual(["pause", "sync", "retire"]);
    expect(names({ ...owned, worker: { ...registered.worker, source_id: null } }, writer)).toEqual([
      "pause",
      "sync",
      "retire",
    ]);
    expect(names(owned, { ...writer, closed: true })).toEqual(["retire"]);
    // An assigned source has no selection to replace, whatever its entry carries.
    expect(names({ ...assigned, owned_by_caller: true, worker: held.worker }, registrant)).toEqual([
      "pause",
      "sync",
      "retire",
    ]);
  });

  // Fails when a caller the server refuses (anyone but the subject that assigned the source,
  // or that subject without the admin role the assignment asks) is offered the edit, when a
  // closed place offers it, or when it is not the menu's first item.
  it("edit is offered to the registrant only", () => {
    const assigner = { ...admin, subject: "sa:host-control" };
    expect(names(assigned, assigner)).toEqual(["edit-assignment", "pause", "sync", "retire"]);
    expect(names({ ...assigned, paused: true }, assigner)).toEqual(["edit-assignment", "resume", "sync", "retire"]);
    // An entry of a server that pauses no source still names who manages it.
    const { paused: _paused, ...older } = assigned;
    expect(names(older, assigner)).toEqual(["edit-assignment", "sync", "retire"]);
    // A writer, the place's administrator and a platform admin who did not assign it.
    expect(names(assigned, writer)).toEqual(["sync"]);
    expect(names(assigned, admin)).toEqual(["sync"]);
    expect(names(assigned, { ...admin, platformAdmin: true })).toEqual(["sync", "retire"]);
    // The assignment asks the admin role of the subject that assigned it too.
    expect(names(assigned, registrant)).not.toContain("edit-assignment");
    // A caller with no subject matches no entry.
    expect(names(assigned, { ...admin, subject: undefined })).toEqual(["sync"]);
    // A closed place takes no assignment.
    expect(names(assigned, { ...assigner, closed: true })).toEqual(["retire"]);
    // A registration is not assigned: its owner edits its selection.
    expect(names({ ...registered, owned_by_caller: true }, assigner)).not.toContain("edit-assignment");
  });

  // Fails when a paused source's Sync now is offered with no reason, when the reason of a
  // withdrawn source is lost to the pause, or when a source that is not paused carries one.
  it("sync now on a paused source carries its reason, after a withdrawn one's", () => {
    const syncItem = (...args: Parameters<typeof sourceActions>) =>
      sourceActions(...args).find((item) => item.action === "sync");
    expect(syncItem({ ...assigned, paused: true }, writer)).toEqual({
      action: "sync",
      reason: "Paused by sa:host-control",
    });
    expect(syncItem({ ...registered, paused: true }, admin)).toEqual({ action: "sync", reason: "Paused" });
    const withdrawn = "Access was withdrawn at the provider. Assign the source again to sync it.";
    expect(syncItem({ ...assigned, paused: true, sync: sync({ status: "revoked" }) }, writer)?.reason).toBe(withdrawn);
    expect(syncItem({ ...assigned, sync: sync({ status: "revoked" }) }, writer)?.reason).toBe(withdrawn);
    expect(syncItem(assigned, writer)).toEqual({ action: "sync" });
    expect(syncItem(registered, admin)).toEqual({ action: "sync" });
  });

  // Fails when a held source offers no way to accept the loss, offers it usable to a caller
  // the server refuses, hides it from a reader, or lists it for a source that holds nothing.
  it("accept the loss is listed only while a retirement is held, with a reason for everyone but the registrant and a platform admin", () => {
    const held = { ...assigned, sync: sync({ status: "ok", absent_held: 12, copies: 40 }) };
    const only = "Only sa:host-control, who assigned this source, or a platform administrator can accept the loss.";
    expect(acceptAbsentOnly("sa:host-control")).toBe(only);
    expect(sourceActions(held, registrant)).toEqual([
      { action: "pause" },
      { action: "sync" },
      { action: "accept-absent" },
      { action: "retire" },
    ]);
    expect(sourceActions(held, platformAdmin)).toEqual([{ action: "accept-absent" }, { action: "retire" }]);
    expect(sourceActions(held, writer)).toEqual([{ action: "sync" }, { action: "accept-absent", reason: only }]);
    expect(sourceActions(held, admin)).toEqual([{ action: "sync" }, { action: "accept-absent", reason: only }]);
    expect(sourceActions(held, reader)).toEqual([{ action: "accept-absent", reason: only }]);
    // Not held, and a server that sends no field: no item for any of them.
    const settled = { ...assigned, sync: sync({ status: "ok", absent_held: 0, copies: 0 }) };
    for (const source of [settled, assigned])
      for (const caller of [registrant, platformAdmin, writer, reader])
        expect(names(source, caller)).not.toContain("accept-absent");
    // A source worker's registration holds no retirement, whatever its entry carries.
    const registration = { ...registered, owned_by_caller: true, sync: held.sync };
    expect(names(registration, writer)).toEqual(["pause", "sync", "retire"]);
    expect(names({ ...registered, sync: held.sync }, reader)).toEqual([]);
    expect(names({ ...held, kind: "gdrive" }, registrant)).toEqual([]);
    // A closed place keeps Retire alone.
    expect(names(held, { ...registrant, closed: true })).toEqual(["retire"]);
    expect(names(held, { ...reader, closed: true })).toEqual([]);
    // The registrant's own reasons: a pause, and before it a withdrawn access.
    const accept = (...args: Parameters<typeof sourceActions>) =>
      sourceActions(...args).find((item) => item.action === "accept-absent");
    expect(accept({ ...held, paused: true }, registrant)).toEqual({
      action: "accept-absent",
      reason: "Paused by sa:host-control",
    });
    expect(accept({ ...held, paused: true }, platformAdmin)?.reason).toBe("Paused by sa:host-control");
    expect(accept({ ...held, sync: { ...held.sync, status: "revoked" } }, registrant)?.reason).toBe(
      "Access was withdrawn at the provider. Assign the source again to sync it.",
    );
    // A caller the server refuses keeps the one reason, paused or not.
    expect(accept({ ...held, paused: true }, writer)?.reason).toBe(only);
  });
});

describe("copiesWords", () => {
  // Fails when a word reads as another's sentence, when an answer without a word claims
  // anything about the copies, or when a word of a later server is dropped.
  it("each copies word has its sentence, and an unknown word is shown as sent", () => {
    expect(copiesWords({ copies: "kept" })).toBe("Stored copies are kept.");
    expect(copiesWords({ copies: "kept" }, "pause")).toBe(
      "Stored copies are kept. They are not served while it is paused.",
    );
    expect(copiesWords({ copies: "kept" }, "resume")).toBe("Stored copies are kept.");
    const times = { copies_withheld_at: "2030-01-02T00:00:00+00:00", copies_delete_at: "2030-01-09T00:00:00+00:00" };
    expect(copiesWords({ copies: "expiring", ...times }, "pause")).toBe(
      "Its copies are withheld after Jan 2, 2030, 00:00 UTC and deleted on Jan 9, 2030, 00:00 UTC unless it is resumed and verified.",
    );
    expect(copiesWords({ copies: "retiring" })).toBe("Its stored copies will be removed.");
    expect(copiesWords({ copies: "none" }, "pause")).toBe("Nothing is stored for this source.");
    expect(copiesWords({ copies: "" }, "pause")).toBe("");
    expect(copiesWords({})).toBe("");
    expect(copiesWords({ copies: "archived" })).toBe("archived");
    expect(copiesWords({ copies: "constructor" })).toBe("constructor");
  });
});

describe("syncRequestWords", () => {
  // Fails when a worker source's request is said to start at the sync worker's pass.
  it("words a worker source's request by its kind", () => {
    const out = { enabled: true, starts_after: "" };
    expect(syncRequestWords(out, "registered")).toBe("Requested. It is read again at its next turn.");
    expect(syncRequestWords(out, "assigned")).toBe("Requested. Its worker starts it at its next check.");
    expect(syncRequestWords(out)).toBe("Requested. It starts at the next scheduled pass.");
    // A registration's request also waits for the switch that keeps worker copies.
    expect(syncRequestWords({ ...out, enabled: false }, "registered")).toBe(
      "Requested. Nothing runs until sync and stored worker copies are on for this deployment.",
    );
    expect(syncRequestWords({ ...out, enabled: false })).toBe(
      "Requested. Sync is off on this deployment: nothing runs until it is on.",
    );
  });
});

describe("capabilityWord", () => {
  // Fails when a word reads as another, when a value the dashboard cannot place (a later
  // server's word, an absent key, a word that names an object member) reads as support, or
  // when the panel's rows change their order.
  it("each capability word has its text and an unknown one reads Not known", () => {
    expect(capabilityWord("supported")).toEqual({ text: "Yes", tone: "ok" });
    expect(capabilityWord("unsupported")).toEqual({ text: "No", tone: "muted" });
    expect(capabilityWord("unknown")).toEqual({ text: "Not known", tone: "muted" });
    for (const value of ["partial", "Supported", "toString", "", null, undefined, true, 1])
      expect(capabilityWord(value)).toEqual({ text: "Not known", tone: "muted" });
    expect(CAPABILITY_ROWS.map((row) => row.key)).toEqual([
      "listing",
      "search",
      "revisions",
      "subscriptions",
      "list_changes",
      "complete_enumeration",
      "removal_evidence",
      "document_permissions",
    ]);
    for (const row of CAPABILITY_ROWS) {
      expect(row.label).not.toBe("");
      expect(row.sentence.endsWith(".")).toBe(true);
    }
  });
});

describe("a source's exclusion list", () => {
  const shared = { kind: "gdrive", credential_mode: "shared", access: "namespace" };
  const assigned = {
    kind: "mcp",
    credential_mode: "worker",
    access: "namespace",
    worker_subject: "sa:docs-sync",
    managed_by: "sa:host-control",
  };
  const reader: SourceCaller = { subject: "rae", admin: false, writer: false, platformAdmin: false, closed: false };

  // Fails when a source the server refuses the op for is offered a list (a mirrored
  // source, another person's connected one, a source worker's registration), or when one
  // of the two kinds that keep a list is offered none.
  it("only a source whose copies live in the namespace has an exclusion list", () => {
    expect(hasExclusionList(assigned)).toBe(true);
    expect(hasExclusionList(shared)).toBe(true);
    expect(hasExclusionList({ ...shared, access: "mirrored" })).toBe(false);
    expect(hasExclusionList({ ...shared, credential_mode: "connected", access: "mirrored" })).toBe(false);
    expect(hasExclusionList({ ...shared, credential_mode: "connected" })).toBe(false);
    // A source worker's registration, whichever marker the row carries.
    expect(hasExclusionList({ kind: "mcp", credential_mode: "worker", access: "namespace" })).toBe(false);
    expect(hasExclusionList({ ...shared, kind: "mcp" })).toBe(false);
  });

  // Fails when a caller the server refuses is offered the buttons with no reason, when
  // the subject that assigned the source or a platform admin is told they cannot, or when
  // a namespace's administrator is taken for an assigned source's manager.
  it("only the source's manager changes its list, and everyone else is told who can", () => {
    const only =
      "Only sa:host-control, who assigned this source, or a platform administrator can change what it excludes.";
    expect(exclusionRefusal(assigned, { ...reader, subject: "sa:host-control" }, "namespace")).toBeNull();
    expect(exclusionRefusal(assigned, { ...reader, platformAdmin: true }, "namespace")).toBeNull();
    expect(exclusionRefusal(assigned, { ...reader, admin: true, writer: true }, "namespace")).toBe(only);
    expect(exclusionRefusal(assigned, reader, "namespace")).toBe(only);
    // A caller with no subject is never the one an empty `managed_by` would name.
    expect(exclusionRefusal(assigned, { ...reader, subject: undefined }, "namespace")).toBe(only);
    expect(exclusionRefusal(shared, { ...reader, admin: true, writer: true }, "namespace")).toBeNull();
    for (const noun of ["namespace", "collection", "repository"] as const)
      expect(exclusionRefusal(shared, { ...reader, writer: true }, noun)).toBe(
        `Only an administrator of this ${noun} can change what its sources exclude.`,
      );
  });

  // Fails when a source that excludes nothing, or one a server a release behind answers,
  // prints a count.
  it("the row counts its exclusions only above zero", () => {
    expect(excludedWords(3)).toBe("3 excluded");
    expect(excludedWords(1)).toBe("1 excluded");
    expect(excludedWords(0)).toBe("");
    expect(excludedWords(undefined)).toBe("");
  });

  // Fails when a document a person tagged `source:` by hand is offered an exclusion, or
  // when a copy names the wrong source.
  it("a document names its source only with both tags", () => {
    expect(sourceOfTags(["team", "source:notes", "source-kind:design_doc"])).toBe("notes");
    expect(sourceOfTags(["source:notes"])).toBe("");
    expect(sourceOfTags(["source-kind:design_doc", "team"])).toBe("");
    expect(sourceOfTags(["source:notes", "source:decks", "source-kind:design_doc"])).toBe("notes");
    expect(sourceOfTags([])).toBe("");
    expect(sourceOfTags(undefined)).toBe("");
  });

  // Fails when a list the server cannot read is taken for an empty one: an assigned source
  // says so by its reason, a source Loom reads itself by its last turn's error.
  it("an unreadable list is read from the reason or the error", () => {
    expect(exclusionsUnreadable(sync({ status: "blocked", reason: "exclusions_unreadable" }))).toBe(true);
    expect(exclusionsUnreadable(sync({ status: "failed", error: "exclusions_unreadable" }))).toBe(true);
    expect(exclusionsUnreadable(sync({ status: "failed", error: "exclusions_unreadable: row 3" }))).toBe(false);
    expect(exclusionsUnreadable(sync({ status: "blocked", reason: "server_off" }))).toBe(false);
    expect(exclusionsUnreadable(sync())).toBe(false);
  });
});

describe("an assignment typed in Add a source", () => {
  // Fails when the form opens on a container, without the server's default limit, or
  // paused: a source saved from an untouched form would then not be the one the server
  // makes by default.
  it("an empty assignment draft selects documents, limits to 2,000 and does not start paused", () => {
    expect(emptyAssignmentDraft()).toEqual({
      workerSubject: "",
      reader: "",
      ref: "",
      generation: "",
      profileDigest: "",
      selection: "selected",
      documents: "",
      container: "",
      changedSince: false,
      maxDocuments: "2000",
      paused: false,
      access: "namespace",
      trust: "",
      trustUnit: "hours",
    });
  });
});

describe("a bound in words", () => {
  // Fails when a whole number of hours reads in minutes, or a part of an hour in hours.
  it("words whole hours in hours and the rest in minutes", () => {
    expect(durationWords(3600)).toBe("1 hour");
    expect(durationWords(604_800)).toBe("168 hours");
    expect(durationWords(600)).toBe("10 minutes");
    expect(durationWords(5400)).toBe("90 minutes");
  });
});

describe("a source's retention in words", () => {
  const W = {
    documents: 214,
    by_type: { meeting_transcript: 200, other_document: 14 },
    decisions_deleted: 1,
    restorable: false as const,
    decisions_kept: 1,
    decisions_exact: true,
    documents_on_hold: 1,
    unknown_time: 1,
    as_of: "",
    expires_at: "",
    preview_sha256: "x",
  };

  // Fails when a kind's days field is worded as another kind's.
  it("words the days field by kind and scope", () => {
    expect(retentionSentence("recording", "")).toEqual({
      lead: "Delete meeting transcripts",
      tail: "days after the meeting",
    });
    expect(retentionSentence("slack", "")).toEqual({ lead: "Delete threads", tail: "days after their last message" });
    expect(retentionSentence("gdrive", "discussions").lead).toBe("Delete meeting transcripts");
    expect(retentionSentence("gdrive", "all").lead).toBe("Delete documents");
    expect(retentionSentence("notion", "all")).toEqual({
      lead: "Delete documents",
      tail: "days after the document's last change",
    });
  });

  // Fails when several item types are not counted apart, a count of 1 reads as plural, or
  // a lower bound reads as exact.
  it("counts what a preview deletes and keeps", () => {
    expect(previewSentences(W, "gdrive", "all", 1)).toEqual([
      "214 documents (200 meeting transcripts, 14 documents) are older than 1 day. They and 1 decision mined only from them will be deleted 1 hour after you confirm, and cannot be restored. Until then, Cancel on the source's row stops it.",
      "1 decision a person kept (pinned, confirmed, edited or with an outcome) stays, with its quotes from these documents, and is marked 'Source gone'.",
      "1 document is on legal hold and will be deleted when the hold is released.",
      "1 document has no date and is kept.",
    ]);
    const one = { ...W, documents: 1, by_type: { meeting_transcript: 1 }, decisions_deleted: 0, decisions_kept: 0 };
    expect(previewSentences({ ...one, documents_on_hold: 0, unknown_time: 0 }, "recording", "", 30)).toEqual([
      "1 meeting transcript is older than 30 days. It will be deleted 1 hour after you confirm, and cannot be restored. Until then, Cancel on the source's row stops it.",
    ]);
    expect(previewDeletes({ ...W, documents: 0, documents_on_hold: 2 })).toBe(true);
    expect(previewDeletes({ ...W, documents: 0, documents_on_hold: 0 })).toBe(false);
  });

  // Fails when a chat thread that loses its older messages goes unsaid, reads as kept, or
  // is saved without the typed confirm and the hour its deletion waits.
  it("says which chat threads lose their older messages", () => {
    const quiet = { ...W, documents: 0, by_type: {}, decisions_deleted: 0, decisions_kept: 0 };
    const none = { ...quiet, documents_on_hold: 0, unknown_time: 0 };
    expect(previewSentences({ ...none, shortened: 1 }, "slack", "", 30)).toEqual([
      "1 thread keeps its newer messages. Its messages older than 30 days will be deleted 1 hour after you confirm, from every earlier version too, and cannot be restored. Until then, Cancel on the source's row stops it.",
    ]);
    const days = { ...none, documents: 2, by_type: { slack_thread: 2 }, shortened: 3 };
    expect(previewSentences(days, "slack", "", 1)[1]).toBe(
      "3 threads keep their newer messages. Their messages older than 1 day will be deleted 1 hour after you confirm, from every earlier version too, and cannot be restored.",
    );
    expect(previewSentences({ ...none, shortened: 0 }, "slack", "", 30)).toEqual([]);
    expect(previewDeletes({ ...none, shortened: 3 })).toBe(true);
    expect(previewDeletes({ ...none, shortened: 0 })).toBe(false);
    // A held thread loses them at the release: said, and confirmed like a held document.
    expect(previewSentences({ ...none, shortened_on_hold: 2 }, "slack", "", 30)).toEqual([
      "2 threads on legal hold lose their messages older than 30 days when the hold is released.",
    ]);
    expect(previewDeletes({ ...none, shortened_on_hold: 1 })).toBe(true);
    const change = { id: "pc_2", cause: "retention", deletes_at: "2999-01-01T00:00:00Z", documents: 0, by_type: {} };
    expect(retentionSavedToast(30, change, "slack", 3)).toMatch(
      /^Retention set to 30 days\. Older messages of 3 threads will be deleted on .+\. Until then, Cancel on the source's row stops it\.$/,
    );
  });

  // Fails when a pending change that only cuts threads reads as "0 documents will be
  // deleted", which tells an admin nothing goes while a cut that cannot be undone waits.
  it("words a pending change that cuts threads as the cut", () => {
    const cut = { cause: "retention", deletes_at: "2999-01-01T00:00:00Z", documents: 0, by_type: {} };
    expect(pendingChangeLine(cut, "slack")).toMatch(
      /^Older messages of chat threads past retention will be deleted on .+\.$/,
    );
    expect(waitingLine(cut, "slack")).toMatch(
      /^A deletion is pending: older messages of chat threads past retention will be deleted on .+\. Stop it/,
    );
    const days = { ...cut, documents: 2, by_type: { slack_thread: 2 } };
    expect(pendingChangeLine(days, "slack")).toMatch(/^2 Slack threads will be deleted on /);
    expect(pendingChangeLine(cut, "recording")).toMatch(/^0 documents will be deleted on /);
  });

  // Fails when a source with no retention says nothing of what keeps its documents, or the
  // clause differs from the SDK's `retention_clause`.
  it("says what keeps a source's documents", () => {
    expect(noRetentionLabel("recording")).toBe("No retention: kept until someone deletes them in Loom");
    expect(noRetentionLabel("gdrive")).toBe("No retention: kept while Drive has them");
    expect(keptWithoutRetention("slack")).toBe("Threads are kept while Slack has them.");
    expect(keptWithoutRetention("recording", true)).toBe("Transcripts are kept while Zoom has them.");
    expect(keptWithoutRetention("gdrive", true)).toBe("Documents are kept while Drive has them.");
    expect(retentionClause(30, "discussions", "gdrive")).toBe(
      "30 days after each document's last change, for meeting transcripts",
    );
    expect(retentionClause(1, "all", "recording")).toBe("1 day after the meeting");
    expect(retentionClause(0, "all", "recording")).toBe("");
    const served = { kind: "gdrive", credential_mode: "shared", access: "namespace", retention_scope: "all" };
    expect(retentionSummary({ ...served, retention_days: 0 })).toBe("No retention: kept while Drive has them");
    expect(retentionSummary({ ...served, retention_days: 7 })).toBe(
      "Retention: 7 days after each document's last change",
    );
    expect(retentionSummary({ ...served, retention_days: 0, retention_unreadable: true })).toBe("");
    expect(retentionSummary({ ...served, retention_days: 0, access: "mirrored" })).toBe("");
    expect(retentionSummary({ ...served, retention_days: undefined })).toBe("");
    // Beside a pending deletion "No retention" would say two things at once.
    const pending = { id: "pc_31", cause: "retention", deletes_at: "", documents: 3, by_type: {} };
    expect(retentionSummary({ ...served, retention_days: 0, pending_changes: [pending] })).toBe("");
    expect(retentionSummary({ ...served, retention_days: 7, pending_changes: [pending] })).toBe(
      "Retention: 7 days after each document's last change",
    );
  });

  it("names the retention that deletes first when it is not the source's", () => {
    expect(effectiveRetentionLine({ days: 90, owner: "namespace", clock: "ingest_time" })).toBe(
      "Namespace retention deletes documents 90 days after they were added.",
    );
    expect(effectiveRetentionLine({ days: 90, owner: "org", clock: "ingest_time" })).toBe(
      "Your organization's retention deletes documents 90 days after they were added.",
    );
    expect(effectiveRetentionLine({ days: 30, owner: "source", clock: "item_time" })).toBe("");
    expect(effectiveRetentionLine(null)).toBe("");
  });

  it("says what retiring a source keeps of its retention", () => {
    const change = { id: "pc_1", cause: "retention", deletes_at: "", documents: 3, by_type: { meeting_transcript: 3 } };
    expect(retireRetentionLines(0, [])).toEqual([]);
    expect(retireRetentionLines(30, [change, { ...change, id: "pc_2" }])).toEqual([
      "Its retention ends with it: the documents you keep stay until someone deletes them.",
      "The pending deletion of 6 meeting transcripts is cancelled; they stay with the documents you keep.",
    ]);
  });

  it("takes a whole number of days from 1 to the server's bound", () => {
    expect(retentionDaysProblem("30")).toBe("");
    expect(retentionDaysProblem("36500")).toBe("");
    for (const bad of ["", "0", "1.5", "-3", "36501", "abc"])
      expect(retentionDaysProblem(bad)).toBe("Retention: a whole number of days from 1 to 36,500.");
  });

  // Fails when the add form sends a retention switched off, sends one through a connected
  // account, leaves out Notion's `all`, or drops a Drive source's scope.
  it("sends an add's retention only when switched on for a shared credential", () => {
    const form = { ...emptySourceForm(), name: "docs", folders: "1AbCdEfGhIjKlMnOp", credential: "{}" };
    expect(sourceAddBody("o", "n", form, true)).not.toHaveProperty("retention");
    const on = { ...form, retentionOn: true, retentionDays: "30" };
    expect(sourceAddBody("o", "n", on, true)).toMatchObject({
      retention: { retention_days: 30, retention_scope: "discussions" },
    });
    expect(sourceAddBody("o", "n", { ...on, kind: "notion" }, true)).toMatchObject({
      retention: { retention_days: 30, retention_scope: "all" },
    });
    expect(sourceAddBody("o", "n", { ...on, kind: "recording" }, true)).toMatchObject({
      retention: { retention_days: 30 },
    });
    expect(
      (sourceAddBody("o", "n", { ...on, kind: "recording" }, true) as { retention?: object }).retention,
    ).not.toHaveProperty("retention_scope");
    expect(sourceAddBody("o", "n", { ...on, credentialMode: "connected" }, true)).not.toHaveProperty("retention");
    expect(sourceAddBody("o", "n", { ...on, kind: "slack", credential: "xoxb-1" }, true)).not.toHaveProperty(
      "retention",
    );
    expect(sourceFormProblems({ ...on, retentionDays: "0" })).toContain(
      "Retention: a whole number of days from 1 to 36,500.",
    );
  });

  // Fails when a Zoom add drops `follow_store`, sends it off, leaves out the retention beside
  // it, or sends it through a connected account, where no retention goes.
  it("sends follow_store on a shared Zoom add, alone or beside a retention", () => {
    const zoom = { ...emptySourceForm(), kind: "recording" as const, name: "standups", credential: "{}" };
    const following = { ...zoom, followStore: true };
    expect(sourceAddBody("o", "n", zoom, true)).not.toHaveProperty("retention");
    expect((sourceAddBody("o", "n", following, true) as { retention?: object }).retention).toEqual({
      follow_store: true,
    });
    const both = { ...following, retentionOn: true, retentionDays: "30" };
    expect((sourceAddBody("o", "n", both, true) as { retention?: object }).retention).toEqual({
      retention_days: 30,
      follow_store: true,
    });
    expect(formFollowStore({ ...following, credentialMode: "connected" })).toBe(false);
    expect(sourceAddBody("o", "n", { ...both, credentialMode: "connected" }, true)).not.toHaveProperty("retention");
    expect(formFollowStore({ ...following, kind: "gdrive" })).toBe(false);
  });
});

describe("turnTimesLine", () => {
  it("words a Zoom source's transcripts by how precisely their turns are placed", () => {
    expect(turnTimesLine("recording", { turn: 1012, marker: 0, section: 6, pending: 12 })).toBe(
      "1,012 of 1,030 transcripts have per-turn times. 12 are being read again; 6 have only their 5-minute section: Zoom no longer has them or they could not be read.",
    );
    expect(turnTimesLine("recording", { turn: 3, marker: 0, section: 0, pending: 1 })).toBe(
      "3 of 4 transcripts have per-turn times. 1 is being read again.",
    );
    expect(turnTimesLine("recording", { turn: 0, marker: 0, section: 1, pending: 0 })).toBe(
      "0 of 1 transcript has per-turn times. 1 has only its 5-minute section: Zoom no longer has it or it could not be read.",
    );
    expect(turnTimesLine("recording", { turn: 5, marker: 0, section: 0, pending: 0 })).toBe(
      "5 of 5 transcripts have per-turn times.",
    );
  });

  it("words a Drive source's Meet transcripts by their time markers", () => {
    expect(turnTimesLine("gdrive", { turn: 0, marker: 412, section: 0, pending: 0 })).toBe(
      "412 Meet transcripts have their time markers.",
    );
    expect(turnTimesLine("gdrive", { turn: 0, marker: 1, section: 2, pending: 3 })).toBe(
      "1 Meet transcript has its time markers. 3 are still being read. 2 have none Loom can read.",
    );
  });

  it("words a Slack source's conversations", () => {
    expect(turnTimesLine("slack", { turn: 40, marker: 0, section: 0, pending: 2 })).toBe(
      "40 of 42 conversations have per-message times.",
    );
  });

  it("is empty for a source with none, a mirrored source and an older server", () => {
    expect(turnTimesLine("recording", {})).toBe("");
    expect(turnTimesLine("gdrive", { turn: 0, marker: 0, section: 0, pending: 0 })).toBe("");
    expect(turnTimesLine("recording", undefined)).toBe("");
  });
});

describe("a rate in requests a second", () => {
  it("prints two significant digits", () => {
    expect(rpsWords(0.8333)).toBe("0.83 req/s");
    expect(rpsWords(5)).toBe("5 req/s");
  });

  it("reads a field: empty is none, anything the server refuses is NaN", () => {
    expect(rpsOf(" ")).toBeNull();
    expect(rpsOf("0.5")).toBe(0.5);
    expect(rpsOf("0.01")).toBe(0.01);
    for (const bad of ["0", "-1", "0.001", "fast", "10001"]) expect(rpsOf(bad)).toBeNaN();
    expect(rpsOf("0.5", 1)).toBeNaN();
  });
});

describe("the largest burst a declared rate takes", () => {
  it("is 100 seconds of requests at the lowest rate, read to a millionth", () => {
    expect(burstMax([])).toBe(0);
    expect(burstMax([0.01])).toBe(1);
    expect(burstMax([2, 0.5])).toBe(50);
    // 100 * 0.29 is 28.999999999999996 in floating point; the server reads 29 too.
    expect(burstMax([0.29])).toBe(29);
  });
});
