import { describe, expect, it } from "vitest";
import fixture from "./speakerPreview.fixture.json";
import {
  NO_IDENTIFIER,
  erasable,
  speakerRequestFromPreview,
  type SpeakerErasureChoices,
  type SpeakerPreview,
} from "./speakerErasure";

// The same fixture `tests/unit/test_speaker_request_builder.py` holds the Python SDK's builder to.
const answer = fixture.saved.answer as unknown as SpeakerPreview;
const choices: SpeakerErasureChoices = {
  identifiers: fixture.saved.request.identifiers,
  keepTitles: fixture.choices.keep_titles,
  includeNamingDecisions: fixture.choices.include_naming_decisions,
  retitleLater: fixture.choices.retitle_later,
  reference: fixture.choices.reference,
  requester: fixture.choices.requester,
};

describe("speakerRequestFromPreview", () => {
  it("builds the request the Python SDK builds from the same preview", () => {
    expect(speakerRequestFromPreview(answer, choices)).toEqual(fixture.request);
  });

  it("refuses a kept title the preview does not list", () => {
    expect(() => speakerRequestFromPreview(answer, { ...choices, keepTitles: ["eng/x"] })).toThrow(
      "keep_titles names no title of this preview: eng/x",
    );
  });

  // Fails when a matched code-host login is left out of the request, so its change-history
  // rows keep their text and later syncs bring them back, or when a left mirror is erased.
  it("keys a preview by upstream IDs alone by the matched IDs and leaves a mirror when told", () => {
    const byLogin: SpeakerPreview = {
      ...answer,
      namespaces: answer.namespaces.map((b) => ({
        ...b,
        resolved: [],
        matched_ids: (b.matched_ids ?? []).filter((m) => m.kind !== "slack"),
      })),
    };
    const ids = { emails: [], slack_user_ids: [], speaker_names: [], upstream_ids: ["github:octo-ana"] };
    expect(erasable(byLogin, ids)).toBe(true);
    const code = "acl-0123456789abcdef0123abcd";
    const body = speakerRequestFromPreview(byLogin, {
      ...choices,
      identifiers: ids,
      keepTitles: [],
      leaveMirrors: [code],
    });
    const scope = JSON.parse(body.scope_value);
    expect(scope.identifiers.upstream_ids).toEqual(["github:octo-ana"]);
    expect(scope.mirrors).toEqual({ [code]: "leave" });
    expect(() => speakerRequestFromPreview(byLogin, { ...choices, leaveMirrors: ["acl-x"] })).toThrow(
      "leave_mirrors names no mirror line of this preview: acl-x",
    );
  });

  // Fails when a preview that matched nothing builds a request the server refuses for
  // naming no one.
  it("refuses a preview that matched no identifier", () => {
    const none: SpeakerPreview = {
      ...answer,
      namespaces: answer.namespaces.map((b) => ({ ...b, resolved: [], matched_ids: [] })),
    };
    const ids = { emails: [], slack_user_ids: [], speaker_names: [], upstream_ids: ["github:octo-ana"] };
    expect(erasable(none, ids)).toBe(false);
    expect(() => speakerRequestFromPreview(none, { ...choices, identifiers: ids, keepTitles: [] })).toThrow(
      NO_IDENTIFIER,
    );
  });
});
