import { describe, expect, it } from "vitest";
import { ApiError, errorRequestId } from "./errors";
import {
  CONDITIONAL_SENTENCES,
  ERROR_CODE_PREFIXES,
  errorLine,
  INGEST_RETRY_SENTENCES,
  humanizeError,
  isRolloutIncomplete,
  refusalLine,
  ROLLOUT_LINE,
} from "./errorWords";

// What the dashboard says for a failure (lib/errorWords.ts): one line that says what
// happened and what to do, and names no cause it is not sure of.

/** The server's answer to a call refused until every live server runs its release. */
const rollout = (o: Partial<ConstructorParameters<typeof ApiError>[0]> = {}) =>
  new ApiError({
    status: 503,
    code: "OVERLOADED",
    message: "Not every replica runs this version yet. Finish the rollout, then retry.",
    detail: { reason: "rollout_incomplete", retry_after_s: 30, retryable: true, category: "capacity" },
    ...o,
  });

describe("humanizeError", () => {
  const api = (o: ConstructorParameters<typeof ApiError>[0]) => humanizeError(new ApiError(o));

  it("reads a dashboard bug or an empty throw as the dashboard's fault, not its text", () => {
    const fault = "Something went wrong in the dashboard. Reload the page.";
    expect(humanizeError(null)).toBe(fault);
    expect(humanizeError("")).toBe(fault);
    expect(humanizeError(new TypeError("Cannot read properties of undefined (reading 'x')"))).toBe(fault);
    expect(humanizeError(new DOMException("the operation is insecure", "SecurityError"))).toBe(fault);
    expect(humanizeError({ code: 1 })).toBe(fault);
  });

  it("passes the parser's words through for text the person supplied", () => {
    expect(humanizeError(new SyntaxError("Unexpected token } in JSON at position 12"))).toBe(
      "Unexpected token } in JSON at position 12",
    );
  });

  it("reads a timed-out call as Loom not answering, and a cancelled one as cancelled", () => {
    expect(humanizeError(new DOMException("signal timed out", "TimeoutError"))).toBe(
      "Loom didn't answer in time. It may still finish; check before trying again.",
    );
    expect(humanizeError(new DOMException("signal is aborted without reason", "AbortError"))).toBe("Cancelled.");
    // A read that timed out left nothing behind to check.
    expect(humanizeError(new DOMException("signal timed out", "TimeoutError"), { read: true })).toBe(
      "Loom didn't answer in time.",
    );
  });

  it("swaps a known code prefix for its sentence and keeps the detail", () => {
    expect(humanizeError(new Error("AUTH_INVALID: token expired"))).toBe("Sign-in rejected: token expired.");
    expect(humanizeError("NOT_FOUND")).toBe("Not found; it may have been deleted, or be somewhere you can't read.");
  });

  // Fails if a form that sends a memory write shows a required suite's refusal as a bare
  // code, or drops the server's sentence, which names the hash results are recorded under.
  it("a suite's refusal reads as held by a required suite", () => {
    expect(
      humanizeError(
        "CHECKS_REQUIRED: 'billing/refunds' is held by required regression suite 'finance' (revision 3, missing)",
      ),
    ).toBe(
      "Held by a required regression suite: 'billing/refunds' is held by required regression suite 'finance' (revision 3, missing).",
    );
  });

  it("passes an unknown code and the dashboard's own words through unchanged", () => {
    expect(humanizeError("SOMETHING_ELSE: detail")).toBe("SOMETHING_ELSE: detail");
    expect(humanizeError("plain message")).toBe("plain message");
    expect(humanizeError(new Error("Pick a file first"))).toBe("Pick a file first");
  });

  it("names a lost connection for the browser's bare network errors", () => {
    const lost =
      "Lost connection to Loom mid-request. The work may still have committed on the server — re-check the list before retrying.";
    expect(humanizeError(new TypeError("Failed to fetch"))).toBe(lost);
    // Chrome's words when the body of an answer is cut after its headers.
    expect(humanizeError(new TypeError("network error"))).toBe(lost);
    // A read lost nothing: no "may still have committed". A caller's own lead-in alone
    // keeps the warning, since most of those are writes.
    expect(humanizeError(new TypeError("Failed to fetch"), { read: true })).toBe("Lost connection to Loom.");
    expect(humanizeError(new TypeError("Failed to fetch"), { bare: true })).toBe(lost);
    expect(humanizeError("fetch failed")).toBe(lost);
    expect(humanizeError("Load failed")).toBe(lost);
    expect(humanizeError("NetworkError when attempting to fetch resource.")).toBe(lost);
  });

  describe("ApiError", () => {
    // Each row: what the server answered, and the one line the person reads.
    const rows: [string, ConstructorParameters<typeof ApiError>[0], string][] = [
      [
        "a taken collection name says why, with nothing about trying again",
        {
          status: 409,
          code: "COLLECTION_NAME_TAKEN",
          message: "the name 'col-x' belonged to a deleted collection in acme: a deleted name is never used again",
          detail: { category: "input", retryable: false, deleted: true, suggestion: "col-x-ab12" },
        },
        "Name taken: the name 'col-x' belonged to a deleted collection in acme: a deleted name is never used again.",
      ],
      [
        "a precondition that is not an edit race names no race",
        {
          status: 409,
          code: "PRECONDITION_FAILED",
          message: "the upload expired; upload the file again",
          detail: { category: "input", retryable: false },
        },
        "Couldn't do that: the upload expired; upload the file again.",
      ],
      [
        "a name clash is not 'input rejected'",
        {
          status: 409,
          code: "PINNED_CONFLICT",
          message: "key x is pinned",
          detail: { category: "input", retryable: false },
        },
        "Couldn't do that: key x is pinned.",
      ],
      [
        "a missing row reads as not found",
        {
          status: 404,
          code: "SOURCE_NOT_FOUND",
          message: "no source s1",
          detail: { category: "input", retryable: false },
        },
        "Not found: no source s1.",
      ],
      [
        "an operator's fix says retrying won't help",
        {
          status: 503,
          code: "GATEWAY_REQUIRED",
          message: "model calls need the inference gateway",
          detail: { category: "configuration", retryable: false },
        },
        "This needs a change to Loom's setup: model calls need the inference gateway. Trying again won't help until that's changed.",
      ],
      [
        "a rate limit says how long to wait",
        {
          status: 429,
          code: "RATE_LIMITED",
          message: "namespace 'x' exceeded its rate limit",
          detail: { category: "capacity", retryable: true, retry_after_s: 3 },
        },
        "Over a limit for now: namespace 'x' exceeded its rate limit. Try again in 3 s.",
      ],
      [
        "the wait comes from the Retry-After header when the body has none",
        {
          status: 503,
          code: "AUTH_UNAVAILABLE",
          message: "the grant store did not answer",
          detail: { category: "dependency", retryable: true },
          retryAfter: 2,
        },
        "A service Loom relies on failed: the grant store did not answer. Try again in 2 s.",
      ],
      [
        "a refusal whose check could not run says so, not 'your role'",
        {
          status: 403,
          code: "AUTH_INSUFFICIENT",
          message: "grants could not be read",
          detail: { category: "dependency", retryable: true },
        },
        "Loom couldn't check your access just now: grants could not be read. Try again in a moment.",
      ],
      [
        "a real refusal names the role",
        {
          status: 403,
          code: "AUTH_INSUFFICIENT",
          message: "writer needed on dev/x",
          detail: { category: "auth", retryable: false },
        },
        "Your role doesn't allow this: writer needed on dev/x.",
      ],
      [
        "an internal error on a write may have left the write behind",
        {
          status: 500,
          code: "INTERNAL_ERROR",
          message: "internal error; request_id=abc",
          detail: { category: "internal", retryable: false },
        },
        "Loom hit an internal error. If it keeps happening, tell your operator. Request id abc. It may have been saved; check before trying again.",
      ],
      [
        "a busy write that may have landed says to check first",
        { status: 503, code: "OVERLOADED", message: "", detail: { category: "capacity", retryable: false } },
        "Loom is busy right now. It may have been saved; check before trying again.",
      ],
      [
        "a write the server marks unsafe to resend keeps that warning though its words say retry",
        {
          status: 503,
          code: "BACKEND_UNAVAILABLE",
          message: "the columns of t cannot be read yet; retry",
          detail: { category: "dependency", retryable: false },
        },
        "A service Loom relies on failed: the columns of t cannot be read yet; retry. It may have been saved; check before trying again.",
      ],
      [
        "no retry tail when the server already says it",
        {
          status: 503,
          code: "EXTRACTION_QUEUE_UNAVAILABLE",
          message: "resending can extract the messages twice",
          detail: { category: "dependency", retryable: true },
        },
        "A service Loom relies on failed: resending can extract the messages twice.",
      ],
      [
        "a migration not applied yet keeps the server's words and says retrying won't help",
        {
          status: 503,
          code: "SCHEMA_PENDING",
          message: "table x missing",
          detail: { category: "configuration", retryable: false },
        },
        "Loom's database is not upgraded for this yet: table x missing. Trying again won't help until that's changed.",
      ],
      [
        "a code with no message is kept in brackets, never as the sentence",
        { status: 422, code: "BAD_SHA", message: "", detail: { category: "input", retryable: false } },
        "Not accepted (BAD_SHA).",
      ],
      ["an unknown status names no cause", { status: 418 }, "Couldn't do that."],
      [
        "a proxy's 503 with no body names no timeout, and warns a writer",
        { status: 503 },
        "Loom didn't answer. It may have been saved; check before trying again.",
      ],
      [
        "a 504 is a timeout",
        { status: 504 },
        "Loom didn't answer in time. It may have been saved; check before trying again.",
      ],
      [
        "a proxy's 503 on a write warns before it gives a wait",
        { status: 503, retryAfter: 5 },
        "Loom didn't answer. It may have been saved; check before trying again.",
      ],
      [
        "a committed write whose search copy lags reads as saved, with no doubt cast",
        {
          status: 503,
          code: "PUBLICATION_PENDING",
          message: "the write is committed; do not repeat it. Its ClickHouse rows follow shortly",
          detail: { category: "dependency", retryable: false, committed: true },
        },
        "Done, but lists and search have not caught up yet, so this page may still show the old state. Don't send it once more; reload in a moment to see the result.",
      ],
      [
        "a request still running names that, not a load problem",
        {
          status: 503,
          code: "IDEMPOTENT_IN_PROGRESS",
          message: "a request with this idempotency key is still running; retry once it answers",
          detail: { category: "capacity", retryable: true },
        },
        "Not done yet: a request with this idempotency key is still running; retry once it answers.",
      ],
      [
        "a call raced by the same person's sign-in in another tab is safe to send once more",
        { status: 401, code: "SIGNED_IN_ELSEWHERE" },
        "You signed in afresh in another tab. Nothing was lost. It is safe to send it once more.",
      ],
      [
        "a reused request key names the reuse, not 'already done'",
        { status: 409, code: "IDEMPOTENT_CONFLICT", message: "Idempotency-Key reused with different body" },
        "This request key was already used for a different request: Idempotency-Key reused with different body.",
      ],
      [
        "a FastAPI 422",
        { status: 422, code: "VALIDATION_FAILED", message: "namespace: field required" },
        "Not accepted: namespace: field required.",
      ],
    ];
    it.each(rows)("%s", (_name, given, line) => {
      expect(api(given)).toBe(line);
    });

    describe("a validation refusal that lists its errors", () => {
      // An op's refusal as the response parser builds it: the error's words are the
      // detail's fixed message, and the fields are in `detail.errors`.
      const FIXED = "Input validation failed";
      const refused = (detail: Record<string, unknown>, requestId = "") =>
        new ApiError({
          status: 422,
          code: "VALIDATION_FAILED",
          message: FIXED,
          requestId,
          detail: { code: "VALIDATION_FAILED", message: FIXED, category: "input", retryable: false, ...detail },
        });
      const WRONG = "Input should be a valid string";
      const wrongTags = (n: number) =>
        Array.from({ length: n }, (_, i) => ({ type: "string_type", loc: ["tags", i], msg: WRONG }));
      const TOO_LONG = { loc: ["label", "tags", 0], msg: "String should have at most 64 characters" };
      const ONE = "label.tags.0: String should have at most 64 characters";

      // Fails when the line of a refused field is the fixed message, which names no field.
      it("names the field of one error in place of the fixed message", () => {
        expect(humanizeError(refused({ errors: [TOO_LONG] }))).toBe(`Not accepted: ${ONE}.`);
      });

      // Fails when the line lists every error, or says nothing of those it does not name.
      it("names the first four and counts the others, listed or left out by the server", () => {
        const four = [0, 1, 2, 3].map((i) => `tags.${i}: ${WRONG}`).join("; ");
        expect(humanizeError(refused({ errors: wrongTags(20), errors_more: 5 }))).toBe(
          `Not accepted: ${four}; and 21 more not listed.`,
        );
        // A server one release behind lists every error and sends no count.
        expect(humanizeError(refused({ errors: wrongTags(6) }))).toBe(`Not accepted: ${four}; and 2 more not listed.`);
        expect(humanizeError(refused({ errors: wrongTags(4) }))).toBe(`Not accepted: ${four}.`);
        expect(humanizeError(refused({ errors: wrongTags(4), errors_more: 1 }))).toBe(
          `Not accepted: ${four}; and 1 more not listed.`,
        );
      });

      it("counts nothing for a count that is not a whole number of 1 or more", () => {
        for (const errors_more of [0, -1, true, "5", 2.5, null])
          expect(humanizeError(refused({ errors: [TOO_LONG], errors_more })), String(errors_more)).toBe(
            `Not accepted: ${ONE}.`,
          );
      });

      // Fails when only the toast's line names the field: an inline line words the error bare.
      it("carries the same words after a caller's lead-in and on an inline line", () => {
        const err = refused({ errors: [TOO_LONG, ...wrongTags(1)] }, "r1");
        const words = `${ONE}; tags.0: ${WRONG}`;
        expect(humanizeError(err, { bare: true })).toBe(`${words}.`);
        expect(errorLine(err, { read: true })).toBe(`${words}. Request id r1.`);
      });

      it("shows an error that names no field as its message alone", () => {
        const errors = [{ loc: [], msg: "Value error, pick one" }, { msg: "Give a tag or a type" }];
        expect(humanizeError(refused({ errors }))).toBe("Not accepted: Value error, pick one; Give a tag or a type.");
      });

      it("skips an entry that says nothing and counts it with the others", () => {
        const errors = ["a text", { loc: ["a"] }, TOO_LONG, { loc: ["b"], msg: 5 }, { loc: ["c"], msg: " " }];
        expect(humanizeError(refused({ errors }))).toBe(`Not accepted: ${ONE}; and 4 more not listed.`);
      });

      // Fails when a dialog's line under the field it names turns into the whole list.
      it("keeps the words a caller built the error with", () => {
        const said = new ApiError({
          status: 422,
          code: "VALIDATION_FAILED",
          message: TOO_LONG.msg,
          detail: refused({ errors: [TOO_LONG, ...wrongTags(5)], errors_more: 3 }).detail,
        });
        expect(humanizeError(said, { bare: true })).toBe("String should have at most 64 characters.");
        expect(humanizeError(said)).toBe("Not accepted: String should have at most 64 characters.");
      });

      it("reads a refusal that lists no usable error as its own words", () => {
        const policy = "the history policy could not be checked";
        expect(
          api({
            status: 403,
            code: "POLICY_FORBIDDEN",
            message: policy,
            detail: { code: "POLICY_FORBIDDEN", message: policy, errors: ["policy gate: x"] },
          }),
        ).toBe(`Blocked by a policy: ${policy}.`);
        // Another code that lists objects keeps its message: the list is a validation refusal's.
        expect(
          api({
            status: 422,
            code: "BAD_LINK",
            message: "unreadable links: x",
            detail: { code: "BAD_LINK", message: "unreadable links: x", errors: [TOO_LONG] },
          }),
        ).toBe("Not accepted: unreadable links: x.");
        const unusable = [[{ loc: ["a"] }, { loc: ["b"], msg: 5 }, "a text", null], [], "x", TOO_LONG, undefined];
        for (const errors of unusable)
          expect(humanizeError(refused({ errors })), JSON.stringify(errors)).toBe(`Not accepted: ${FIXED}.`);
      });

      it("leaves a route's own 422, whose words the parser already joined, as it is", () => {
        expect(api({ status: 422, code: "VALIDATION_FAILED", message: "namespace: field required" })).toBe(
          "Not accepted: namespace: field required.",
        );
        // A body with no message and no detail message: both empty, and the list speaks.
        expect(
          api({ status: 422, code: "VALIDATION_FAILED", detail: { code: "VALIDATION_FAILED", errors: [TOO_LONG] } }),
        ).toBe(`Not accepted: ${ONE}.`);
      });
    });

    it("keeps a name at the start of the server's words as written", () => {
      expect(
        humanizeError(new ApiError({ status: 403, code: "AUTH_INSUFFICIENT", message: "acme is the only admin" }), {
          bare: true,
        }),
      ).toBe("Your role doesn't allow this — acme is the only admin.");
    });

    it("joins a code's sentence to the server's words with one dash, none inside the sentence", () => {
      expect(
        humanizeError(new ApiError({ status: 403, code: "SELF_SIGNUP_DISABLED", message: "set by the operator" }), {
          bare: true,
        }),
      ).toBe("Sign-up is off on this instance; ask your operator — set by the operator.");
    });

    it("keeps the category's words after a caller's lead-in for a code with no message", () => {
      expect(
        humanizeError(
          new ApiError({ status: 503, code: "SOME_NEW_CODE", detail: { category: "capacity", retryable: true } }),
          { bare: true },
        ),
      ).toBe("Loom is busy (SOME_NEW_CODE). Try again in a moment.");
    });

    it("names only the status after a caller's lead-in when nothing else was said", () => {
      expect(humanizeError(new ApiError({ status: 418 }), { bare: true })).toBe("Loom answered with status 418.");
    });

    it("says an internal error's request id once, in the line, wherever it is shown", () => {
      const err = new ApiError({
        status: 500,
        code: "INTERNAL_ERROR",
        message: "internal error; request_id=r9",
        requestId: "r9",
        detail: { category: "internal", retryable: false },
      });
      const line = "Loom hit an internal error. If it keeps happening, tell your operator. Request id r9.";
      expect(humanizeError(err, { read: true })).toBe(line);
      expect(errorLine(err, { read: true })).toBe(line);
    });

    it("takes an internal error's id from the server's words when the header is missing", () => {
      const err = new ApiError({
        status: 500,
        code: "INTERNAL_ERROR",
        message: "internal error; request_id=r7",
        detail: { category: "internal", retryable: false },
      });
      expect(humanizeError(err, { read: true })).toBe(
        "Loom hit an internal error. If it keeps happening, tell your operator. Request id r7.",
      );
    });

    it("tells a read what a 5xx leaves to do, with no write warning", () => {
      expect(humanizeError(new ApiError({ status: 503, retryAfter: 5 }), { read: true })).toBe(
        "Loom didn't answer. Try again in 5 s.",
      );
      expect(humanizeError(new ApiError({ status: 504 }), { read: true })).toBe("Loom didn't answer in time.");
      expect(
        humanizeError(
          new ApiError({ status: 500, code: "INTERNAL_ERROR", detail: { category: "internal", retryable: false } }),
          { read: true },
        ),
      ).toBe("Loom hit an internal error. If it keeps happening, tell your operator.");
    });

    it("tells a read, not a writer, that the call can go again when the server marked it unsafe", () => {
      const busy = new ApiError({
        status: 503,
        code: "OVERLOADED",
        detail: { category: "capacity", retryable: false },
      });
      expect(humanizeError(busy, { read: true })).toBe("Loom is busy right now. Try again in a moment.");
      expect(humanizeError(busy)).toBe("Loom is busy right now. It may have been saved; check before trying again.");
    });

    it("an ok answer whose body is unreadable may have been a committed write", () => {
      const err = new ApiError({ status: 200, code: "ANSWER_UNREADABLE" });
      expect(humanizeError(err)).toBe(
        "Loom's answer could not be read; a proxy in front of it may have answered instead. It may have been saved; check before trying again.",
      );
      expect(humanizeError(err, { read: true })).toBe(
        "Loom's answer could not be read; a proxy in front of it may have answered instead. Try again in a moment.",
      );
    });

    it("leaves the lead-in to a caller that brings its own", () => {
      const err = new ApiError({
        status: 409,
        code: "PRECONDITION_FAILED",
        message: "the name col-x is taken in acme.",
      });
      expect(humanizeError(err, { bare: true })).toBe("the name col-x is taken in acme.");
      expect(humanizeError(new ApiError({ status: 404 }), { bare: true })).toBe("Not found.");
      // A code's own sentence carries the next step, so it stays.
      expect(
        humanizeError(new ApiError({ status: 403, code: "AUTH_INSUFFICIENT", message: "admin needed on t" }), {
          bare: true,
        }),
      ).toBe("Your role doesn't allow this — admin needed on t.");
    });

    // Fails if a call refused until every server runs the release reads as a busy server, or
    // keeps the server's words and a second "try again" after the line's own.
    it("words a refusal that waits for every server to run the release as an upgrade", () => {
      const waiting = rollout();
      expect(humanizeError(waiting)).toBe(ROLLOUT_LINE);
      expect(humanizeError(waiting, { bare: true })).toBe(ROLLOUT_LINE);
      expect(humanizeError(waiting, { read: true })).toBe(ROLLOUT_LINE);
      expect(ROLLOUT_LINE).toBe("Loom is finishing an upgrade on its servers; try again in a minute.");
    });

    it("keeps the busy line and its retry tail for load, whatever other reason it names", () => {
      const busy = (detail: Record<string, unknown>) =>
        api({ status: 503, code: "OVERLOADED", message: "the write pool is full", detail });
      const load = { category: "capacity", retryable: true, retry_after_s: 30 };
      expect(busy(load)).toBe("Loom is busy right now: the write pool is full. Try again in 30 s.");
      expect(busy({ ...load, reason: "rules_unread" })).toBe(
        "Loom is busy right now: the write pool is full. Try again in 30 s.",
      );
    });

    it("tells the upgrade's refusal by its code and its reason together", () => {
      expect(isRolloutIncomplete(rollout())).toBe(true);
      expect(isRolloutIncomplete(rollout({ code: "BACKEND_UNAVAILABLE" }))).toBe(false);
      expect(isRolloutIncomplete(rollout({ detail: { reason: "holds_not_ready" } }))).toBe(false);
      expect(isRolloutIncomplete(new Error("OVERLOADED: rollout_incomplete"))).toBe(false);
      expect(isRolloutIncomplete(null)).toBe(false);
    });

    it("keeps the retry tail when the server's words only contain the letters of 'again'", () => {
      expect(
        api({
          status: 503,
          code: "OVERLOADED",
          message: "writes against it are queued",
          detail: { category: "capacity", retryable: true },
        }),
      ).toBe("Loom is busy right now: writes against it are queued. Try again in a moment.");
    });

    it("joins a plain CODE: detail string after a caller's lead-in with a dash, as an ApiError", () => {
      expect(humanizeError(new Error("AUTH_INVALID: token expired"), { bare: true })).toBe(
        "Sign-in rejected — token expired.",
      );
    });

    it("says a refusal about the token as the token's, and a role refusal as the role's", () => {
      const refused = (reason?: string) =>
        new ApiError({ status: 403, code: "AUTH_INSUFFICIENT", message: "m", detail: reason ? { reason } : {} });
      for (const reason of ["org_wide", "narrowed", "token_expires_soon", "sign_in_required"])
        expect(humanizeError(refused(reason)), reason).toBe("This token can't do this: m.");
      expect(humanizeError(refused("narrowed"), { bare: true })).toBe("This token can't do this — m.");
      expect(humanizeError(refused("x"))).toBe("Your role doesn't allow this: m.");
      expect(humanizeError(refused())).toBe("Your role doesn't allow this: m.");
    });

    it("leaves a read's retry advice to the server's words when they already give it", () => {
      expect(
        humanizeError(
          new ApiError({
            status: 503,
            code: "BACKEND_UNAVAILABLE",
            message: "the columns of t cannot be read yet; retry",
            detail: { category: "dependency", retryable: false },
          }),
          { read: true },
        ),
      ).toBe("A service Loom relies on failed: the columns of t cannot be read yet; retry.");
    });

    // Fails when a refused ingest retry reads as a generic conflict, or a reason another op
    // sends under the same code borrows an ingest sentence.
    it("words a refused ingest retry by its reason, the server's words after it", () => {
      const refused = (reason: string, message: string) =>
        api({ status: 409, code: "PRECONDITION_FAILED", message, detail: { reason } });
      expect(refused("original_gone", "the uploaded original is no longer stored")).toBe(
        "The uploaded file has expired: the uploaded original is no longer stored.",
      );
      expect(refused("superseded", "a later write of this document landed")).toBe(
        "A newer version of this document is live: a later write of this document landed.",
      );
      expect(refused("cancel_requested", "the job was cancelled")).toBe(
        "This upload was stopped: the job was cancelled.",
      );
      expect(refused("preview_changed", "the preview no longer holds")).not.toMatch(
        /^(The uploaded|A newer|This upload)/,
      );
    });

    it("leaves retry advice to the tail: no code sentence says to try again", () => {
      for (const [code, sentence] of Object.entries({
        ...ERROR_CODE_PREFIXES,
        ...CONDITIONAL_SENTENCES,
        ...INGEST_RETRY_SENTENCES,
      })) {
        expect(sentence, code).not.toMatch(/retry|again|resend/i);
      }
    });

    it("keeps a dash out of every code sentence: a bare line joins the server's words with one", () => {
      for (const [code, sentence] of Object.entries({ ...ERROR_CODE_PREFIXES, ...CONDITIONAL_SENTENCES })) {
        expect(sentence, code).not.toMatch(/—/);
      }
    });

    it("words the upload's refusals, for when the format list could not check the file first", () => {
      expect(api({ status: 415, code: "UNSUPPORTED_FILE", message: ".doc files are not supported" })).toBe(
        "Loom can't read this file type: .doc files are not supported.",
      );
    });

    it("says a session ended, except where there is no session to sign in to", () => {
      expect(api({ status: 401, code: "AUTH_INVALID", message: "missing bearer token" })).toBe(
        "Your session ended — sign in again.",
      );
      const ended = new ApiError({ status: 401, code: "AUTH_INVALID", message: "token jti 'j1' is revoked" });
      ended.sessionEnded = true;
      expect(humanizeError(ended)).toBe("Your session ended — sign in again.");
      expect(api({ status: 401, code: "AUTH_INVALID", message: "token jti 'j1' is revoked" })).toBe(
        "Sign-in rejected: token jti 'j1' is revoked.",
      );
      for (const flag of ["__LOOM_AUTH_DISABLED", "__LOOM_PROXY_AUTH"] as const) {
        window[flag] = true;
        try {
          expect(api({ status: 401, code: "AUTH_INVALID", message: "missing bearer token" })).toBe(
            "Sign-in rejected: missing bearer token.",
          );
        } finally {
          delete window[flag];
        }
      }
    });

    it("exposes the request id for the support line", () => {
      expect(errorRequestId(new ApiError({ status: 500, requestId: "req-1" }))).toBe("req-1");
      expect(errorRequestId(new Error("boom"))).toBe("");
      expect(errorRequestId(null)).toBe("");
    });
  });
});

describe("errorLine", () => {
  it("closes the reason before the request id, and words a lost read as a read", () => {
    expect(
      errorLine(
        new ApiError({ status: 409, code: "PRECONDITION_FAILED", message: "the upload expired", requestId: "r1" }),
      ),
    ).toBe("the upload expired. Request id r1.");
    expect(errorLine(new TypeError("Failed to fetch"), { read: true })).toBe("Lost connection to Loom.");
    // Without `read` the line keeps the warning that a write may have landed.
    expect(errorLine(new TypeError("Failed to fetch"))).toMatch(/may still have committed/);
  });

  it("closes the upgrade's line before the request id, with nothing between them", () => {
    expect(errorLine(rollout({ requestId: "req-r" }))).toBe(`${ROLLOUT_LINE} Request id req-r.`);
  });
});

describe("refusalLine", () => {
  // Fails if a dialog's refused change shows the server's words for the upgrade's refusal,
  // or a lead-in and a retry tail for a refusal the server worded.
  it("says the server's words alone, and the upgrade's line for the upgrade's refusal", () => {
    const busy = new ApiError({
      status: 503,
      code: "OVERLOADED",
      message: "Another change of these rules is running",
      detail: { retryable: true, retry_after_s: 5 },
    });
    expect(refusalLine(busy)).toBe("Another change of these rules is running.");
    expect(refusalLine(rollout())).toBe(ROLLOUT_LINE);
    const unworded = new ApiError({ status: 403, code: "AUTH_INSUFFICIENT" });
    expect(refusalLine(unworded)).toBe(humanizeError(unworded));
    expect(refusalLine(new TypeError("Failed to fetch"))).toMatch(/may still have committed/);
  });
});
