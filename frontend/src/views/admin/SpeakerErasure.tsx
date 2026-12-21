import { useEffect, useId, useRef, useState } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { Link } from "@clickhouse/click-ui/Link";
import { Table } from "@clickhouse/click-ui/Table";
import { TextAreaField } from "@clickhouse/click-ui/TextAreaField";
import { TextField } from "@clickhouse/click-ui/TextField";
import {
  CHAT_KIND,
  SPEAKER_PREVIEW_MS,
  erasable,
  requestSpeakerErasure,
  speakerPreview,
  speakerRequestFromPreview,
  type MatchStep,
  type PerDocument,
  type SpeakerMatchedId,
  type SpeakerMirrorLine,
  type SpeakerPreview,
  type SpeakerPreviewBody,
  type SpeakerPreviewDocument,
  type SpeakerPreviewNamespace,
  type SpeakerResolved,
} from "../../api/speakerErasure";
import { useIdentity, useStore } from "../../lib/state";
import { hasOrgAdminClaim } from "../../lib/role";
import { ApiError } from "../../lib/errors";
import { humanizeError, isRolloutIncomplete } from "../../lib/errorWords";
import { confirmAction } from "../../components/ConfirmDialog";
import { toast } from "../../components/Toast";
import { Alert, ChoiceGroup, Chip, SectionHeading, TipTarget, type AlertProps } from "../../components/ui";

/** Rows a document group shows at first, and each "Show more" adds. */
export const GROUP_PAGE = 50;
/** The most namespaces one preview names (the server's bound). */
const MAX_NAMED = 500;

const ITEM_NOUNS: Record<string, [string, string]> = {
  meeting_transcript: ["transcript", "transcripts"],
  slack_thread: ["Slack thread", "Slack threads"],
  slack_channel_day: ["Slack channel day", "Slack channel days"],
  issue_thread: ["issue", "issues"],
};
const STEPS: Record<MatchStep, string> = {
  email: "stored beside the email",
  slack_id: "found from the email by the Slack workspace",
  supplied: "given",
};
const ROW_KINDS: Record<string, string> = {
  change: "Change",
  review_comment: "Review comment on",
  issue: "Issue",
  read_back: "Description read back of",
};
const NO_DISPLAY_NAME =
  "No display name in the turns this preview lists or from the chat source for this member ID; add the name others mention them by as a name.";
const LEFT_OUT_HELP =
  "An ID left out matches no document in the next preview, though a document that stores the email beside it still matches by the email.";
// Why a namespace goes unchecked, the causes `unchecked_namespaces` covers, and what to do
// about those that previewing it again at once does not change.
const UNCHECKED_WHY =
  "A namespace goes unchecked when the preview ran out of time, past the first 500 namespaces, past the first 200 mirrors whose copies it counts, when its chats store more than 100 Slack member IDs beside the emails, when more than 1,000 of its documents wait for delivery to ClickHouse, or when the Slack member IDs found for the emails there, with those of the namespaces checked before it, would pass the 20 one erasure takes. Documents waiting for delivery land in a moment: preview again then. One still unchecked when previewed alone holds more member IDs for the emails than one erasure takes: preview it by the person's member IDs or names without the email, which leaves out what matches only by the email.";
const NOTHING_TO_ERASE =
  "This preview matched no account and was given no email, Slack member ID or name, so an erasure would name no one. Preview again with one of them.";
const BASIS: Record<SpeakerPreviewDocument["match_basis"], string> = {
  email: "email",
  uid: "account",
  slack_id: "Slack ID",
  name_only: "name only",
};
const TIMED_OUT = "The preview took too long. Preview fewer namespaces, or try again.";
const STALE =
  "This person's words in a selected document changed since the preview, or Loom no longer holds the preview. Preview again; your choices are kept.";
/** An org-wide preview the server refuses for the namespaces it would search: the tab
 *  names no `namespace.list`, so it says this and opens the Chosen namespaces picker. */
export const ORG_TOO_LARGE_LINE =
  "Too many namespaces for one org-wide preview; choose namespaces to preview (500 at a time).";
const STARTED = "Erasure started; it shows below as in progress until it ends";
const ALSO_USER = "Also erase what is filed under this email…";
/** The word the admin types to erase. */
export const CONFIRM_WORD = "erase";

type Where = "here" | "chosen" | "all";
type Ns = string;

function plural(n: number, one: string, many: string): string {
  return `${n.toLocaleString()} ${n === 1 ? one : many}`;
}

function nounOf(itemType: string, n: number): string {
  const [one, many] = ITEM_NOUNS[itemType] ?? ["document", "documents"];
  return n === 1 ? one : many;
}

function day(value: string | null): string {
  return value ? value.slice(0, 10) : "no date";
}

/** The values a field holds: one per line, and with `commas` also comma-separated. */
export function listed(text: string, commas: boolean): string[] {
  const parts = text.split(commas ? /[\n,]/ : /\n/).map((v) => v.trim());
  return [...new Set(parts.filter(Boolean))];
}

/** The selection an answer previewed: per document, the names an erasure removes. */
export function selectionOf(answer: SpeakerPreview): PerDocument<string[]> {
  const out: PerDocument<string[]> = {};
  for (const b of answer.namespaces) {
    out[b.namespace] = Object.fromEntries(b.documents.map((d) => [d.source_uri, d.selected_names]));
  }
  return out;
}

function sameNames(a: string[], b: string[]): boolean {
  return a.length === b.length && a.every((n) => b.includes(n));
}

/** What a later preview sends of the choices: only the documents narrowed from every
 *  matched name, each with the names `added` since the answer. A document the selection
 *  does not name erases every name matched in it, so a name added later is selected
 *  wherever it matches, as in a narrowed document; the server keeps only names that match. */
export function narrowedSelection(
  answer: SpeakerPreview,
  selection: PerDocument<string[]>,
  added: string[],
): PerDocument<string[]> {
  const out: PerDocument<string[]> = {};
  for (const b of answer.namespaces) {
    for (const d of b.documents) {
      const picked = selection[b.namespace]?.[d.source_uri] ?? d.selected_names;
      if (sameNames(picked, d.matched_names)) continue;
      const names = picked.length > 0 ? [...picked, ...added.filter((n) => !picked.includes(n))] : [];
      (out[b.namespace] ??= {})[d.source_uri] = names;
    }
  }
  return out;
}

/** What a later preview compares with: each listed document's turn hashes and revision.
 * A namespace that listed none is left out, so the server keeps it a light block. */
export function earlierOf(answer: SpeakerPreview): Pick<SpeakerPreviewBody, "earlier" | "earlier_revisions"> {
  const earlier: PerDocument<string[]> = {};
  const earlier_revisions: PerDocument<number> = {};
  for (const b of answer.namespaces) {
    if (b.documents.length === 0) continue;
    earlier[b.namespace] = Object.fromEntries(b.documents.map((d) => [d.source_uri, d.turn_sha256s]));
    earlier_revisions[b.namespace] = Object.fromEntries(b.documents.map((d) => [d.source_uri, d.revision]));
  }
  return { earlier, earlier_revisions };
}

/** "Found in 18 transcripts and 4 Slack threads in 2 namespaces: 312 turns." */
export function foundLine(answer: SpeakerPreview): string {
  const byType = new Map<string, number>();
  let turns = 0;
  const places = answer.namespaces.filter((b) => b.documents.length > 0);
  for (const d of places.flatMap((b) => b.documents)) {
    const kind = ITEM_NOUNS[d.item_type] ? d.item_type : "other";
    byType.set(kind, (byType.get(kind) ?? 0) + 1);
    turns += d.turns;
  }
  const kinds = [...byType].map(([kind, n]) => `${n.toLocaleString()} ${nounOf(kind, n)}`);
  const what = kinds.length > 1 ? `${kinds.slice(0, -1).join(", ")} and ${kinds[kinds.length - 1]}` : kinds[0];
  const where = places.length > 1 ? ` in ${places.length} namespaces` : "";
  return `Found in ${what}${where}: ${plural(turns, "turn", "turns")}.`;
}

interface Group {
  key: string;
  namespace: Ns;
  source: string;
  documents: SpeakerPreviewDocument[];
  nameOnly: boolean;
}

/** Documents by namespace, then by source; the groups holding a name-only match first. */
export function groupsOf(answer: SpeakerPreview): Group[] {
  const groups = new Map<string, Group>();
  for (const b of answer.namespaces) {
    for (const d of b.documents) {
      const key = `${b.namespace}\u0000${d.source_name}`;
      const g = groups.get(key) ?? {
        key,
        namespace: b.namespace,
        source: d.source_name,
        documents: [],
        nameOnly: false,
      };
      g.documents.push(d);
      g.nameOnly ||= d.match_basis === "name_only";
      groups.set(key, g);
    }
  }
  return [...groups.values()].sort(
    (a, b) =>
      Number(b.nameOnly) - Number(a.nameOnly) ||
      a.namespace.localeCompare(b.namespace) ||
      a.source.localeCompare(b.source),
  );
}

/** The choices made against the answer on screen; none is in the preview's hash. */
interface Choices {
  keepTitles: string[];
  includeNamingDecisions: boolean;
  retitleLater: boolean;
  /** The mirror codes whose copies the erasure leaves; every other mirror line is included. */
  leaveMirrors: string[];
}

/** The confirm step's summary, from the answer on screen and the choices made against it. */
export function confirmSummary(answer: SpeakerPreview, choices: Choices): string[] {
  const docs = answer.namespaces.flatMap((b) => b.documents);
  const selected = docs.filter((d) => d.selected_names.length > 0);
  const titles = answer.namespaces.flatMap((b) =>
    b.titles_naming.filter((t) => t.can_retitle).map((t) => `${b.namespace}/${t.source_uri}`),
  );
  const kept = titles.filter((t) => choices.keepTitles.includes(t)).length;
  const quoting = answer.namespaces.reduce((n, b) => n + b.decisions_quoting.length, 0);
  const naming = choices.includeNamingDecisions
    ? answer.namespaces.reduce((n, b) => n + b.decisions_naming.length, 0)
    : 0;
  const decisions = quoting + naming;
  const lines = [
    `Erase this person's words? Their turns are removed from ${plural(selected.length, "document", "documents")}, ` +
      `${plural(titles.length - kept, "title is", "titles are")} rewritten, older versions are purged, and ` +
      `${plural(decisions, "decision is", "decisions are")} deleted. Later syncs will not bring them back. This cannot be undone.`,
  ];
  const names = [...new Set(selected.filter((d) => d.match_basis === "name_only").flatMap((d) => d.selected_names))];
  if (names.length > 0) {
    lines.push(
      `Future meetings will also drop turns by anyone shown as ${names.map((n) => `'${n}'`).join(", ")} unless their email differs.`,
    );
  }
  const held = selected.filter((d) => d.on_hold);
  if (held.length > 0) {
    const ids = [...new Set(held.flatMap((d) => d.hold_ids))].sort().join(", ");
    const turns = held.reduce((n, d) => n + d.turns, 0);
    lines.push(
      `Their ${plural(turns, "turn", "turns")} in ${plural(held.length, "document", "documents")} on legal hold ${ids} ` +
        "stay searchable until the hold is released, then are erased.",
    );
  }
  if (kept > 0) {
    lines.push(
      `${plural(kept, "title that names them is", "titles that name them are")} kept, and the erasure record lists ${kept === 1 ? "it" : "them"}.`,
    );
  }
  const gone = selected.filter((d) => d.deleted).length;
  if (gone > 0) {
    lines.push(
      `${plural(gone, "deleted document is", "deleted documents are")} removed for good: ${gone === 1 ? "it" : "they"} can no longer be restored.`,
    );
  }
  for (const b of answer.namespaces) {
    for (const m of b.mirrors ?? []) lines.push(mirrorLine(m, null, choices.leaveMirrors.includes(m.code)));
    const rows = (b.code_rows ?? []).length + (b.code_rows_more ?? 0);
    if (rows > 0) {
      lines.push(
        `${plural(rows, "change-history row", "change-history rows")} by this person's login in ${b.namespace} ${rows === 1 ? "loses its" : "lose their"} text: each keeps its number, files and merge commit.`,
      );
    }
  }
  const outside = answer.namespaces.reduce((n, b) => n + b.decisions_outside_scope, 0);
  if (outside > 0) {
    lines.push(
      `${plural(outside, "decision that quotes", "decisions that quote")} this person ${outside === 1 ? "is" : "are"} in namespaces you don't administer and ${outside === 1 ? "stays" : "stay"}; an org admin's erasure deletes ${outside === 1 ? "it" : "them"}.`,
    );
  }
  return lines;
}

/** What a mirror line says: the per-item copies a person erasure erases the person's words
 *  in, or leaves when `left`, and those of a source no longer mirrored, which the switch is
 *  retiring. */
export function mirrorLine(
  line: Pick<SpeakerMirrorLine, "sources" | "retiring">,
  count?: number | null,
  left = false,
): string {
  const retiring = new Set(line.retiring ?? []);
  const kept = line.sources.filter((s) => !retiring.has(s));
  const switched = line.sources.filter((s) => retiring.has(s));
  // The count is of the person's documents in the whole mirror, whichever source wrote them.
  const mirror =
    count == null ? "a mirror" : `a mirror holding ${plural(count, "document", "documents")} of this person's`;
  const said: string[] = [];
  if (kept.length > 0) {
    said.push(
      `${kept.join(", ")} ${kept.length === 1 ? "keeps" : "keep"} per-item copies in ${mirror}: ` +
        (left
          ? "this erasure leaves them. Removing the source or erasing the namespace removes them."
          : "this erasure erases this person's words there too, whether or not you can read the mirror."),
    );
  }
  if (switched.length > 0) {
    const one = switched.length === 1;
    said.push(
      `${switched.join(", ")} ${one ? "is" : "are"} no longer mirrored: ${one ? "its" : "their"} copies ${kept.length > 0 ? "there" : `in ${mirror}`} are being retired by the switch and need no action.`,
    );
  }
  return said.join(" ");
}

/** One matched account, once for every block that answers it, with the namespaces it was
 *  answered in. */
export interface MatchedAccount extends SpeakerMatchedId {
  namespaces: string[];
}

/** Each matched account once, by kind and ID: every block that its documents may key
 *  answers a chat member ID, so the blocks repeat it. Its display names are those of every
 *  block, and it has no display name only where no block shows one. */
export function matchedAccounts(answer: SpeakerPreview): MatchedAccount[] {
  const out = new Map<string, MatchedAccount>();
  for (const b of answer.namespaces) {
    for (const m of b.matched_ids ?? []) {
      const key = `${m.kind}:${m.id}`;
      const seen = out.get(key);
      if (!seen) {
        out.set(key, { ...m, display_names: [...m.display_names], namespaces: [b.namespace] });
        continue;
      }
      seen.namespaces.push(b.namespace);
      seen.display_names.push(...m.display_names.filter((n) => !seen.display_names.includes(n)));
      seen.current_name ||= m.current_name;
      seen.no_display_name ||= m.no_display_name;
    }
  }
  return [...out.values()].map((a) => ({
    ...a,
    display_names: a.display_names.sort(),
    no_display_name: a.no_display_name && a.display_names.length === 0 && !a.current_name,
  }));
}

/** The member IDs each workspace's lookup found for an email, each line once. A line with
 *  no workspace holds IDs only a stored chat holds beside the email: `matched_ids` shows
 *  those, with how they were found. */
export function resolvedLines(answer: SpeakerPreview): SpeakerResolved[] {
  const out = new Map<string, SpeakerResolved>();
  for (const b of answer.namespaces) {
    for (const r of b.resolved ?? []) {
      const key = `${r.email}/${r.workspace}`;
      if (r.workspace && !out.has(key)) out.set(key, r);
    }
  }
  return [...out.values()];
}

const NAMESPACES_SHOWN = 5;

function inNamespaces(names: string[]): string {
  if (names.length <= NAMESPACES_SHOWN) return `In ${names.join(", ")}.`;
  const rest = names.length - NAMESPACES_SHOWN;
  return `In ${plural(names.length, "namespace", "namespaces")}: ${names.slice(0, NAMESPACES_SHOWN).join(", ")} and ${rest.toLocaleString()} more.`;
}

/** One matched account as the preview shows it: the id in clear, how it was found, and
 *  the names it shows. */
export function matchedLine(m: SpeakerMatchedId): string {
  const parts = [`${m.kind} ${m.id}: ${STEPS[m.step]}`];
  if (m.display_names.length > 0) parts.push(`shown as ${m.display_names.join(", ")}`);
  if (m.current_name) parts.push(`now ${m.current_name}`);
  const line = parts.join("; ");
  return m.no_display_name ? `${line}. ${NO_DISPLAY_NAME}` : `${line}.`;
}

/** Why the erasure was refused, in the words its page shows; `stale` sends it back to the
 *  preview with the choices kept. */
export function erasureRefusal(e: unknown): { text: string; stale: boolean } {
  if (e instanceof ApiError) {
    const field = (key: string): string => {
      const v = e.detail[key];
      return typeof v === "string" ? v : "";
    };
    const reason = field("reason");
    if (reason === "preview_stale") return { text: STALE, stale: true };
    if (reason === "suppressions_full") {
      // The bound is a live setting: the refusal names it rather than a number.
      const setting = field("setting") || "erasure_keep_out_max_entries";
      return {
        text:
          `${field("namespace") || "This namespace"} already keeps out of later syncs as many erased people as ${setting} allows. ` +
          `Remove entries no longer needed under Words kept out, or have a platform admin raise ${setting}, then erase again.`,
        stale: false,
      };
    }
    // A refusal that waits for every server to run the release reads as an upgrade, never as load.
    if (isRolloutIncomplete(e)) return { text: humanizeError(e), stale: false };
    if (e.code === "OVERLOADED") return { text: e.serverMessage || e.message, stale: false };
    if (e.code === "AUTH_INSUFFICIENT") return { text: "Erasing across namespaces needs an org admin.", stale: false };
  }
  return { text: humanizeError(e), stale: false };
}

/** What the page starts with when an erasure's details open it: the erasure's namespaces
 *  (an org admin's choice; anyone else previews their namespace) and a user erasure's
 *  email. The record holds identifiers only as hashes, so nothing else is filled in. A
 *  removal request opens it with the requester's verified email as the person and as the
 *  erasure's requester, and names itself (`reportId`): the erasure takes the request. */
export interface SpeakerStart {
  namespaces?: string[];
  email?: string;
  requester?: string;
  reportId?: string;
}

/** The page that erases one person's words and items across sources: who, then where their
 *  words and items are and what an erasure would change, then a confirm step whose summary is built
 *  from the answer on screen. Identifiers and the answer stay in component state only: a
 *  reload returns to the erasures table. `onAlsoUser`, given to an org admin, is offered
 *  with the started toast to erase the first email's user across the org. */
export function SpeakerErasure({
  onBack,
  start = {},
  onAlsoUser,
}: {
  onBack: (started?: boolean) => void;
  start?: SpeakerStart;
  onAlsoUser?: (userId: string) => void;
}) {
  const identity = useIdentity();
  const whoami = useStore((s) => s.whoami);
  const mine = useStore((s) => s.myNamespaces);
  const orgAdmin = hasOrgAdminClaim(whoami);
  const startNamespaces = start.namespaces ?? [];
  const startsHere = startNamespaces.length === 1 && startNamespaces[0] === identity.namespace;
  const startsChosen = orgAdmin && startNamespaces.length > 0 && !startsHere;
  const [where, setWhere] = useState<Where>(startsChosen || (orgAdmin && !identity.namespace) ? "chosen" : "here");
  const [chosen, setChosen] = useState<string[]>(startsChosen ? startNamespaces : []);
  // The namespaces offered to choose: the caller's, and those the erasure named, so none of
  // its namespaces is chosen out of sight.
  const offered = [
    ...new Set([...(mine ?? []).filter((m) => m.status !== "pending").map((m) => m.namespace), ...startNamespaces]),
  ];
  const [emails, setEmails] = useState(start.email ?? "");
  const [slackIds, setSlackIds] = useState("");
  const [accounts, setAccounts] = useState("");
  const [names, setNames] = useState("");
  const [reference, setReference] = useState("");
  const [answer, setAnswer] = useState<SpeakerPreview | null>(null);
  const [confirming, setConfirming] = useState(false);
  const [erasing, setErasing] = useState(false);
  const [choices, setChoices] = useState<Choices>({
    keepTitles: [],
    includeNamingDecisions: false,
    retitleLater: true,
    leaveMirrors: [],
  });
  // The namespaces and names the answer's request named, and the namespaces an earlier
  // answer left unchecked past them: Preview again sends the namespaces again, keeps the
  // rest unchecked, and adds the names chosen since to the narrowed documents.
  const [asked, setAsked] = useState<string[]>([]);
  const [askedRest, setAskedRest] = useState<string[]>([]);
  const [askedNames, setAskedNames] = useState<string[]>([]);
  const [selection, setSelection] = useState<PerDocument<string[]>>({});
  const [suggested, setSuggested] = useState<string[]>([]);
  // Slack member IDs the admin marked as not this person's: the next preview leaves them out.
  const [leftOut, setLeftOut] = useState<string[]>([]);
  const [changed, setChanged] = useState(false);
  const [busy, setBusy] = useState<string | null>(null);
  const [failure, setFailure] = useState<string | null>(null);
  const call = useRef<AbortController | null>(null);
  const headingId = useId();
  useEffect(() => () => call.current?.abort(), []);

  const typedNames = listed(names, false);
  const upstreamIds = listed(accounts, true);
  const identifiers = {
    emails: listed(emails, true),
    slack_user_ids: listed(slackIds, true),
    speaker_names: [...typedNames, ...suggested.filter((s) => !typedNames.includes(s))],
    // Each sent only when there is one, as the Python SDK sends them.
    ...(upstreamIds.length > 0 ? { upstream_ids: upstreamIds } : {}),
    ...(leftOut.length > 0 ? { left_out_slack_user_ids: leftOut } : {}),
  };
  const someone =
    identifiers.emails.length +
      identifiers.slack_user_ids.length +
      identifiers.speaker_names.length +
      upstreamIds.length >
    0;
  const named = where === "all" ? ["*"] : where === "chosen" ? chosen : identity.namespace ? [identity.namespace] : [];
  const ready = someone && named.length > 0 && named.length <= MAX_NAMED && busy === null;

  /** `rest`: the namespaces an earlier answer left unchecked past these, kept unchecked in
   *  the new answer so later previews reach each one once. */
  const run = async (namespaces: string[], again: boolean, rest: string[] = []) => {
    const controller = new AbortController();
    call.current = controller;
    const searching =
      namespaces[0] === "*"
        ? "all your namespaces"
        : namespaces.length === 1
          ? "this namespace"
          : `${namespaces.length.toLocaleString()} namespaces`;
    setBusy(`Searching ${searching} for this person's words. This can take up to a minute.`);
    setFailure(null);
    const body: SpeakerPreviewBody = { namespaces, identifiers };
    if (again && answer) {
      const added = identifiers.speaker_names.filter((n) => !askedNames.includes(n));
      Object.assign(body, { selection: narrowedSelection(answer, selection, added) }, earlierOf(answer));
    }
    try {
      const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(SPEAKER_PREVIEW_MS)]);
      const answered = await speakerPreview(identity.org, body, signal);
      const left = [...new Set([...answered.unchecked_namespaces, ...rest])];
      const next = rest.length > 0 ? { ...answered, unchecked_namespaces: left } : answered;
      setAnswer(next);
      setAsked(namespaces);
      setAskedRest(rest);
      setAskedNames(identifiers.speaker_names);
      setSelection(selectionOf(next));
      setChanged(false);
      // A kept title the new answer no longer lists is dropped with it.
      const titles = new Set(
        next.namespaces.flatMap((b) => b.titles_naming.map((t) => `${b.namespace}/${t.source_uri}`)),
      );
      // So is a left mirror it no longer answers.
      const codes = new Set(next.namespaces.flatMap((b) => (b.mirrors ?? []).map((m) => m.code)));
      setChoices((c) => ({
        ...c,
        keepTitles: c.keepTitles.filter((t) => titles.has(t)),
        leaveMirrors: c.leaveMirrors.filter((m) => codes.has(m)),
      }));
      requestAnimationFrame(() => document.getElementById(headingId)?.focus());
    } catch (e) {
      // Cancel returns to where it came from, every entry and choice kept, with no message.
      if (controller.signal.aborted) return;
      const name = typeof e === "object" && e !== null && "name" in e ? String(e.name) : "";
      if (name === "TimeoutError") setFailure(TIMED_OUT);
      else if (e instanceof ApiError && e.detail["reason"] === "preview_org_too_large") {
        setFailure(ORG_TOO_LARGE_LINE);
        setWhere("chosen");
      } else if (e instanceof ApiError && e.code === "HOLDS_UNREADABLE") setFailure(e.serverMessage || e.message);
      else setFailure(humanizeError(e, { read: true }));
    } finally {
      if (call.current === controller) {
        call.current = null;
        setBusy(null);
      }
    }
  };

  const previewAgain = () => void run(asked, true, askedRest);

  const leave = async () => {
    if (answer && !(await confirmAction({ title: "Leave this erasure?", message: "Your choices are lost." }))) return;
    onBack();
  };

  const choose = (next: PerDocument<string[]>) => {
    setSelection(next);
    setChanged(true);
  };

  const erase = async () => {
    if (!answer) return;
    setErasing(true);
    setFailure(null);
    try {
      const body = speakerRequestFromPreview(answer, {
        identifiers: { ...identifiers, speaker_names: askedNames },
        keepTitles: choices.keepTitles,
        includeNamingDecisions: choices.includeNamingDecisions,
        retitleLater: choices.retitleLater,
        reference: reference.trim(),
        requester: start.requester || whoami?.subject || "dashboard",
        reportId: start.reportId,
        leaveMirrors: choices.leaveMirrors,
      });
      await requestSpeakerErasure(identity.org, body);
      const first = identifiers.emails[0];
      if (onAlsoUser && first) toast(STARTED, "ok", { action: { label: ALSO_USER, run: () => onAlsoUser(first) } });
      else toast(STARTED, "ok");
      onBack(true);
    } catch (e) {
      const refused = erasureRefusal(e);
      setFailure(refused.text);
      if (refused.stale) setConfirming(false);
    } finally {
      setErasing(false);
    }
  };

  return (
    <div className="space-y-4">
      <nav aria-label="Breadcrumb" className="text-sm">
        <Link component="button" type="button" size="sm" onClick={() => void leave()}>
          Erasures
        </Link>
        <span aria-hidden="true"> › </span>
        <span aria-current="page">Erase a person's words</span>
      </nav>
      <SectionHeading id={headingId} level={2} focusable label="Erase a person's words" />
      {busy !== null && (
        <div className="flex items-center gap-3">
          <span role="status" className="text-sm">
            {busy}
          </span>
          <Button type="secondary" htmlType="button" onClick={() => call.current?.abort()}>
            Cancel
          </Button>
        </div>
      )}
      {failure && (
        <Notice role="alert" state="danger" text={failure}>
          <Button
            type="secondary"
            htmlType="button"
            disabled={answer === null ? !ready : busy !== null}
            onClick={() => (answer === null ? void run(named, false) : previewAgain())}
          >
            Preview again
          </Button>
        </Notice>
      )}
      {answer === null ? (
        <form
          className="space-y-4"
          onSubmit={(e) => {
            e.preventDefault();
            if (ready) void run(named, false);
          }}
        >
          {orgAdmin ? (
            <ChoiceGroup
              label="Where"
              value={where}
              onChange={setWhere}
              disabled={busy !== null}
              options={[
                ...(identity.namespace
                  ? [{ value: "here" as const, label: `This namespace (${identity.namespace})` }]
                  : []),
                { value: "chosen", label: "Chosen namespaces" },
                { value: "all", label: "All namespaces" },
              ]}
            />
          ) : (
            <p className="text-sm">
              Namespace: <span className="font-mono">{identity.namespace}</span>
            </p>
          )}
          {orgAdmin && where === "chosen" && (
            <fieldset className="max-h-48 space-y-1 overflow-y-auto">
              <legend className="text-sm font-medium">Namespaces</legend>
              {offered.map((ns) => (
                <Checkbox
                  key={ns}
                  label={ns}
                  checked={chosen.includes(ns)}
                  disabled={busy !== null}
                  onCheckedChange={(on) => setChosen((c) => (on === true ? [...c, ns] : c.filter((n) => n !== ns)))}
                />
              ))}
            </fieldset>
          )}
          <Field
            label="Email addresses"
            helper="The most precise: matches Zoom participants and Slack members."
            value={emails}
            onChange={setEmails}
            disabled={busy !== null}
          />
          <Field
            label="Slack member IDs"
            helper="Usually not needed: Loom finds them from the email when the Slack app may read emails."
            value={slackIds}
            onChange={setSlackIds}
            disabled={busy !== null}
          />
          <Field
            label="Accounts in other sources"
            helper="KIND:ID as the source writes it, one per line, such as the code-host login github:octo."
            value={accounts}
            onChange={setAccounts}
            disabled={busy !== null}
          />
          <Field
            label="Names as they appear in transcripts"
            helper="Exact match, one per line. It can include other people with the same name. After the first preview, Loom suggests names this person appears under."
            value={names}
            onChange={setNames}
            disabled={busy !== null}
          />
          <Reference value={reference} onChange={setReference} disabled={busy !== null} />
          <Button type="primary" htmlType="submit" disabled={!ready}>
            Preview
          </Button>
        </form>
      ) : confirming ? (
        <ConfirmStep
          answer={answer}
          choices={choices}
          onChoices={setChoices}
          busy={busy !== null || erasing}
          erasing={erasing}
          onErase={() => void erase()}
          onAgain={previewAgain}
          onBack={() => setConfirming(false)}
        />
      ) : (
        <PreviewStep
          answer={answer}
          selection={selection}
          onChoose={choose}
          suggested={suggested}
          onSuggest={(label) => {
            setSuggested((s) => (s.includes(label) ? s.filter((x) => x !== label) : [...s, label]));
            setChanged(true);
          }}
          leftOut={leftOut}
          onLeaveOut={(id) => {
            setLeftOut((l) => (l.includes(id) ? l.filter((x) => x !== id) : [...l, id]));
            setChanged(true);
          }}
          changed={changed}
          busy={busy !== null}
          onAgain={previewAgain}
          onUnchecked={() =>
            void run(
              answer.unchecked_namespaces.slice(0, MAX_NAMED),
              false,
              answer.unchecked_namespaces.slice(MAX_NAMED),
            )
          }
          erasable={erasable(answer, { ...identifiers, speaker_names: askedNames })}
          onContinue={() => setConfirming(true)}
          onBack={() => void leave()}
        />
      )}
    </div>
  );
}

/** An alert and the one action that answers it, below it. */
function Notice({ children, ...alert }: AlertProps & { children: React.ReactNode }) {
  return (
    <div className="space-y-2">
      <Alert {...alert} />
      {children}
    </div>
  );
}

function Field({
  label,
  helper,
  value,
  onChange,
  disabled,
}: {
  label: string;
  helper: string;
  value: string;
  onChange: (v: string) => void;
  disabled: boolean;
}) {
  const id = useId();
  return (
    <div className="space-y-1">
      <TextAreaField
        label={label}
        value={value}
        onChange={onChange}
        readOnly={disabled}
        rows={2}
        aria-describedby={id}
      />
      <p id={id} className="text-xs text-text-muted">
        {helper}
      </p>
    </div>
  );
}

function Reference({ value, onChange, disabled }: { value: string; onChange: (v: string) => void; disabled: boolean }) {
  const id = useId();
  return (
    <div className="space-y-1">
      <TextField label="Reference" value={value} onChange={onChange} readOnly={disabled} aria-describedby={id} />
      <p id={id} className="text-xs text-text-muted">
        The request's ticket id. Don't include the person's name or email.
      </p>
    </div>
  );
}

function PreviewStep({
  answer,
  selection,
  onChoose,
  suggested,
  onSuggest,
  leftOut,
  onLeaveOut,
  changed,
  busy,
  onAgain,
  onUnchecked,
  erasable,
  onContinue,
  onBack,
}: {
  answer: SpeakerPreview;
  selection: PerDocument<string[]>;
  onChoose: (next: PerDocument<string[]>) => void;
  suggested: string[];
  onSuggest: (label: string) => void;
  leftOut: string[];
  onLeaveOut: (id: string) => void;
  changed: boolean;
  busy: boolean;
  onAgain: () => void;
  onUnchecked: () => void;
  /** Whether an erasure built from the answer names the person by anything it takes. */
  erasable: boolean;
  onContinue: () => void;
  onBack: () => void;
}) {
  const blocks = answer.namespaces;
  const helperId = useId();
  const docs = blocks.flatMap((b) => b.documents);
  // With several namespaces a line says which one it is about.
  const where = (ns: Ns) => (blocks.length > 1 ? `${ns}: ` : "");
  const unchecked = blocks.flatMap((b) => b.unchecked.map((u) => ({ ns: b.namespace, ...u })));
  const suggestions = blocks.flatMap((b) => b.name_suggestions.map((s) => ({ ns: b.namespace, ...s })));
  const left = answer.unchecked_namespaces.length;
  const setDoc = (ns: Ns, uri: string, names: string[]) =>
    onChoose({ ...selection, [ns]: { ...selection[ns], [uri]: names } });

  return (
    <div className="space-y-4">
      {changed && (
        <Notice state="info" text="Your choices changed. Preview again to see what this selection would erase.">
          <Button type="primary" htmlType="button" disabled={busy} onClick={onAgain}>
            Preview again
          </Button>
        </Notice>
      )}
      {unchecked.map((u) => (
        <Alert key={`${u.ns}/${u.source_name}/${u.reason}`} state="warning" text={`${where(u.ns)}${u.hint}`} />
      ))}
      {left > 0 && (
        <Notice state="warning" text={`${plural(left, "namespace was", "namespaces were")} not checked.`}>
          <Button type="secondary" htmlType="button" disabled={busy} onClick={onUnchecked}>
            Preview those namespaces
          </Button>
          <p className="text-xs text-text-muted">{UNCHECKED_WHY}</p>
        </Notice>
      )}
      {resolvedLines(answer).map((r) => (
        <p key={`${r.workspace}/${r.email}`} className="text-sm">
          {r.email} is {r.member_ids.join(", ")} in the Slack workspace {r.workspace}.
        </p>
      ))}
      <MatchedIds answer={answer} leftOut={leftOut} busy={busy} onLeaveOut={onLeaveOut} />
      <LeftOut answer={answer} leftOut={leftOut} busy={busy} onLeaveOut={onLeaveOut} />
      {(answer.search_forms ?? []).length > 0 && (
        <p className="text-sm">Forms a text may name this person by: {answer.search_forms?.join(", ")}</p>
      )}
      {blocks.map((b) => (
        <HeldLine key={b.namespace} block={b} />
      ))}
      <p className="text-sm font-medium">
        {docs.length > 0
          ? foundLine(answer)
          : blocks.some((b) => (b.code_rows ?? []).length > 0)
            ? "No document matches; the change history below does."
            : "No match by these identifiers in the documents Loom could check."}
      </p>
      {suggestions.length > 0 && (
        <fieldset className="space-y-1">
          <legend className="text-sm font-medium">Names this person may appear under</legend>
          {suggestions.map((s) => (
            <div key={`${s.ns}/${s.label}`}>
              <Checkbox
                label={`${s.label} (${where(s.ns)}${s.sources.map((src) => `${plural(src.items, "document", "documents")} of ${src.name || "uploads"}`).join(", ")})`}
                checked={suggested.includes(s.label)}
                disabled={busy}
                onCheckedChange={() => onSuggest(s.label)}
              />
              {s.sample_turn && <p className="ml-6 text-xs text-text-muted">“{s.sample_turn}”</p>}
            </div>
          ))}
        </fieldset>
      )}
      {groupsOf(answer).map((g) => (
        <DocumentGroup
          key={g.key}
          group={g}
          selection={selection[g.namespace] ?? {}}
          busy={busy}
          onDoc={(uri, names) => setDoc(g.namespace, uri, names)}
          onAll={(names) => onChoose({ ...selection, [g.namespace]: { ...selection[g.namespace], ...names } })}
        />
      ))}
      {blocks
        .filter((b) => b.documents_more > 0)
        .map((b) => (
          <p key={b.namespace} className="text-sm">
            {b.documents.length.toLocaleString()} of {(b.documents.length + b.documents_more).toLocaleString()}{" "}
            documents in {b.namespace} are listed. Erasing also removes this person's turns from the{" "}
            {plural(b.documents_more, "other that matches", "others that match")} by email or Slack ID, never from
            name-only ones.
          </p>
        ))}
      {blocks.map((b) => (
        <CodeRows key={b.namespace} block={b} />
      ))}
      {blocks.flatMap((b) =>
        (b.mirrors ?? []).map((m) => (
          <Alert
            key={`${b.namespace}/${m.code}`}
            state="info"
            text={`${where(b.namespace)}${mirrorLine(m, m.count)}`}
          />
        )),
      )}
      <Titles blocks={blocks} />
      <Decisions blocks={blocks} />
      {blocks.flatMap((b) => b.changes).length > 0 && (
        <ul className="list-disc pl-5 text-sm">
          {blocks.flatMap((b) =>
            b.changes.map((c, i) => (
              <li key={`${b.namespace}/${i}`}>
                {where(b.namespace)}
                {c}
              </li>
            )),
          )}
        </ul>
      )}
      <div className="flex flex-wrap items-center gap-2">
        <Button
          type="primary"
          htmlType="button"
          disabled={changed || busy || !erasable}
          aria-describedby={changed || !erasable ? helperId : undefined}
          onClick={onContinue}
        >
          Continue
        </Button>
        <Button type="secondary" htmlType="button" onClick={onBack}>
          Back to erasures
        </Button>
      </div>
      {(changed || !erasable) && (
        <p id={helperId} className="text-xs text-text-muted">
          {changed ? "Preview again to see what this selection erases." : NOTHING_TO_ERASE}
        </p>
      )}
    </div>
  );
}

/** The last step: the summary of what the answer on screen erases, the choices none of
 *  which needs a new preview, and the typed word. Any choice clears the word. */
function ConfirmStep({
  answer,
  choices,
  onChoices,
  busy,
  erasing,
  onErase,
  onAgain,
  onBack,
}: {
  answer: SpeakerPreview;
  choices: Choices;
  onChoices: (next: Choices) => void;
  busy: boolean;
  erasing: boolean;
  onErase: () => void;
  onAgain: () => void;
  onBack: () => void;
}) {
  const [typed, setTyped] = useState("");
  // A new answer (Preview again) rebuilds the summary and clears the word too.
  useEffect(() => setTyped(""), [answer]);
  const change = (next: Partial<Choices>) => {
    onChoices({ ...choices, ...next });
    setTyped("");
  };
  const titles = answer.namespaces.flatMap((b) =>
    b.titles_naming.filter((t) => t.can_retitle).map((t) => ({ token: `${b.namespace}/${t.source_uri}`, ...t })),
  );
  const naming = answer.namespaces.reduce((n, b) => n + b.decisions_naming.length, 0);
  const mirrors = answer.namespaces.flatMap((b) =>
    (b.mirrors ?? []).filter((m) => m.sources.some((src) => !(m.retiring ?? []).includes(src))),
  );
  return (
    <div className="space-y-4">
      {confirmSummary(answer, choices).map((line) => (
        <p key={line} className="text-sm">
          {line}
        </p>
      ))}
      {titles.length > 0 && (
        <fieldset className="space-y-1">
          <legend className="text-sm font-medium">Titles that name this person</legend>
          {titles.map((t) => (
            <Checkbox
              key={t.token}
              label={`Keep “${t.title}”`}
              checked={choices.keepTitles.includes(t.token)}
              disabled={busy}
              onCheckedChange={(on) =>
                change({
                  keepTitles:
                    on === true ? [...choices.keepTitles, t.token] : choices.keepTitles.filter((x) => x !== t.token),
                })
              }
            />
          ))}
        </fieldset>
      )}
      {mirrors.length > 0 && (
        <fieldset className="space-y-1">
          <legend className="text-sm font-medium">Mirrors of per-item sources</legend>
          {mirrors.map((m) => (
            <Checkbox
              key={m.code}
              label={`Leave the copies ${m.sources.join(", ")} ${m.sources.length === 1 ? "keeps" : "keep"} in mirror ${m.code}`}
              checked={choices.leaveMirrors.includes(m.code)}
              disabled={busy}
              onCheckedChange={(on) =>
                change({
                  leaveMirrors:
                    on === true ? [...choices.leaveMirrors, m.code] : choices.leaveMirrors.filter((x) => x !== m.code),
                })
              }
            />
          ))}
        </fieldset>
      )}
      {naming > 0 && (
        <Checkbox
          label={`Also delete the ${plural(naming, "decision", "decisions")} that name this person without quoting them`}
          checked={choices.includeNamingDecisions}
          disabled={busy}
          onCheckedChange={(on) => change({ includeNamingDecisions: on === true })}
        />
      )}
      <Checkbox
        label="Rewrite the titles of later meetings that name this person"
        checked={choices.retitleLater}
        disabled={busy}
        onCheckedChange={(on) => change({ retitleLater: on === true })}
      />
      <TextField label={`Type ${CONFIRM_WORD} to confirm.`} value={typed} onChange={setTyped} readOnly={busy} />
      <div className="flex flex-wrap gap-2">
        <Button
          type="danger"
          htmlType="button"
          loading={erasing}
          disabled={busy || typed.trim() !== CONFIRM_WORD}
          onClick={onErase}
        >
          Erase
        </Button>
        <Button type="secondary" htmlType="button" disabled={busy} onClick={onAgain}>
          Preview again
        </Button>
        <Button type="secondary" htmlType="button" disabled={busy} onClick={onBack}>
          Back
        </Button>
      </div>
    </div>
  );
}

function HeldLine({ block }: { block: SpeakerPreviewNamespace }) {
  const held = block.documents.filter((d) => d.on_hold);
  if (held.length === 0) return null;
  const ids = [...new Set(held.flatMap((d) => d.hold_ids))].sort().join(", ");
  const turns = held.reduce((n, d) => n + d.turns, 0);
  const kinds = new Set(held.map((d) => d.item_type));
  const noun = kinds.size === 1 ? nounOf([...kinds][0], held.length) : held.length === 1 ? "document" : "documents";
  return (
    <p className="text-sm">
      {held.length.toLocaleString()} {noun} {held.length === 1 ? "is" : "are"} on legal hold {ids}: this person's{" "}
      {plural(turns, "turn", "turns")} in {held.length === 1 ? "it stay" : "them stay"} searchable until the hold is
      released, and an erasure would erase them then.
    </p>
  );
}

function DocumentGroup({
  group,
  selection,
  busy,
  onDoc,
  onAll,
}: {
  group: Group;
  selection: Record<string, string[]>;
  busy: boolean;
  onDoc: (uri: string, names: string[]) => void;
  onAll: (names: Record<string, string[]>) => void;
}) {
  const [open, setOpen] = useState(group.nameOnly);
  const [shown, setShown] = useState(GROUP_PAGE);
  const bodyId = useId();
  const picked = (d: SpeakerPreviewDocument) => selection[d.source_uri] ?? d.selected_names;
  const on = group.documents.filter((d) => picked(d).length > 0).length;
  const turns = group.documents.reduce((n, d) => n + (picked(d).length > 0 ? d.turns : 0), 0);
  const source = group.source || "Uploads";
  const label = `${group.namespace} · ${source} · ${plural(group.documents.length, "document", "documents")} · ${plural(turns, "turn", "turns")}`;
  const all = on === group.documents.length;
  return (
    <section className="space-y-2">
      <div className="flex items-start gap-2">
        <Checkbox
          aria-label={`Every document of ${source} in ${group.namespace}`}
          checked={all ? true : on > 0 ? "indeterminate" : false}
          disabled={busy}
          onCheckedChange={() =>
            onAll(Object.fromEntries(group.documents.map((d) => [d.source_uri, all ? [] : d.matched_names])))
          }
        />
        <SectionHeading level={3} label={label} fold={{ open, onToggle: () => setOpen((o) => !o), controls: bodyId }} />
      </div>
      {group.nameOnly && <p className="text-sm">Name only: these can be other people with the same name.</p>}
      <div id={bodyId} hidden={!open}>
        {open && (
          <Table
            aria-label={label}
            size="sm"
            headers={[{ label: "Document" }, { label: "Names" }, { label: "Match", width: "96px" }, { label: "State" }]}
            rows={group.documents.slice(0, shown).map((d) => {
              const names = picked(d);
              const title = d.title || "Untitled";
              return {
                id: d.source_uri,
                items: [
                  {
                    label: (
                      <Checkbox
                        label={`${title} · ${day(d.item_time)}`}
                        checked={names.length > 0}
                        disabled={busy}
                        onCheckedChange={() => onDoc(d.source_uri, names.length > 0 ? [] : d.matched_names)}
                      />
                    ),
                  },
                  {
                    label: (
                      <span className="flex flex-wrap gap-1">
                        {d.matched_names.map((n) => (
                          <Chip
                            key={n}
                            label={n}
                            selected={names.includes(n)}
                            disabled={busy}
                            ariaLabel={`${n} in ${title}`}
                            onClick={() =>
                              onDoc(
                                d.source_uri,
                                names.includes(n)
                                  ? names.filter((x) => x !== n)
                                  : d.matched_names.filter((x) => x === n || names.includes(x)),
                              )
                            }
                          />
                        ))}
                      </span>
                    ),
                  },
                  {
                    label: (
                      <Badge
                        text={BASIS[d.match_basis]}
                        state={d.match_basis === "name_only" ? "warning" : "neutral"}
                        size="sm"
                      />
                    ),
                  },
                  { label: <DocumentState doc={d} on={names.length > 0} /> },
                ],
              };
            })}
          />
        )}
        {open && group.documents.length > shown && (
          <Button type="secondary" htmlType="button" onClick={() => setShown((n) => n + GROUP_PAGE)}>
            Show {Math.min(GROUP_PAGE, group.documents.length - shown)} more
          </Button>
        )}
      </div>
    </section>
  );
}

/** A Slack member ID the preview found from an email: the admin may leave it out. A given
 *  one is removed from the Slack member IDs field instead. */
function leavable(m: SpeakerMatchedId): boolean {
  return m.kind === CHAT_KIND && m.step !== "supplied";
}

function MatchedIds({
  answer,
  leftOut,
  busy,
  onLeaveOut,
}: {
  answer: SpeakerPreview;
  leftOut: string[];
  busy: boolean;
  onLeaveOut: (id: string) => void;
}) {
  const accounts = matchedAccounts(answer);
  if (accounts.length === 0) return null;
  // With several namespaces an account says where it was answered.
  const several = answer.namespaces.length > 1;
  return (
    <section className="space-y-1">
      <p className="text-sm font-medium">Accounts matched (check that each is this person's)</p>
      {accounts.some(leavable) && <p className="text-xs text-text-muted">{LEFT_OUT_HELP}</p>}
      <ul className="list-disc pl-5 text-sm">
        {accounts.map((m) => (
          <li key={`${m.kind}:${m.id}`}>
            {several ? `${matchedLine(m)} ${inNamespaces(m.namespaces)}` : matchedLine(m)}
            {leavable(m) && (
              <Checkbox
                label={`${m.id} is not this person's: leave it out`}
                checked={leftOut.includes(m.id)}
                disabled={busy}
                onCheckedChange={() => onLeaveOut(m.id)}
              />
            )}
          </li>
        ))}
      </ul>
    </section>
  );
}

/** The Slack member IDs left out that the answer no longer matches: clearing one matches it
 *  again in the next preview. */
function LeftOut({
  answer,
  leftOut,
  busy,
  onLeaveOut,
}: {
  answer: SpeakerPreview;
  leftOut: string[];
  busy: boolean;
  onLeaveOut: (id: string) => void;
}) {
  const matched = new Set(answer.namespaces.flatMap((b) => (b.matched_ids ?? []).map((m) => m.id)));
  const shown = leftOut.filter((id) => !matched.has(id));
  if (shown.length === 0) return null;
  return (
    <fieldset className="space-y-1">
      <legend className="text-sm font-medium">Slack member IDs left out as not this person's</legend>
      {shown.map((id) => (
        <Checkbox key={id} label={id} checked disabled={busy} onCheckedChange={() => onLeaveOut(id)} />
      ))}
    </fieldset>
  );
}

function CodeRows({ block }: { block: SpeakerPreviewNamespace }) {
  const [shown, setShown] = useState(GROUP_PAGE);
  const rows = block.code_rows ?? [];
  if (rows.length === 0) return null;
  const total = rows.length + (block.code_rows_more ?? 0);
  return (
    <section className="space-y-1">
      <p className="text-sm font-medium">
        {block.namespace} · {rows[0].repository} · {plural(total, "change-history row", "change-history rows")} by this
        person's login
        {block.code_rows_more ? ` (${rows.length.toLocaleString()} listed)` : ""}
      </p>
      <ul className="list-disc pl-5 text-sm">
        {rows.slice(0, shown).map((r, i) => (
          <li key={`${r.row_kind}/${r.number}/${i}`}>
            {ROW_KINDS[r.row_kind] ?? r.row_kind} #{r.number} · {day(r.time)}
          </li>
        ))}
      </ul>
      {rows.length > shown && (
        <Button type="secondary" htmlType="button" onClick={() => setShown((n) => n + GROUP_PAGE)}>
          Show {Math.min(GROUP_PAGE, rows.length - shown)} more
        </Button>
      )}
    </section>
  );
}

// No badge for a speaker or a participant: the turn count or "Participant only" says it.
const ROLES: Record<NonNullable<SpeakerPreviewDocument["role"]>, string> = {
  authored: "Author",
  commented: "Commenter",
  spoke: "",
  participant: "",
};

function DocumentState({ doc, on }: { doc: SpeakerPreviewDocument; on: boolean }) {
  return (
    <span className="inline-flex flex-wrap items-center gap-1 text-xs">
      {!on ? "Left out" : doc.participant_only ? "Participant only" : plural(doc.turns, "turn", "turns")}
      {doc.role && ROLES[doc.role] ? <Badge text={ROLES[doc.role]} state="neutral" size="sm" /> : null}
      {doc.deleted && (
        <TipTarget tip="Erasing removes it for good: it can no longer be restored">
          <Badge text="Deleted, still restorable" state="neutral" size="sm" />
        </TipTarget>
      )}
      {doc.on_hold && <Badge text={`Legal hold ${doc.hold_ids.join(", ")}`} state="warning" size="sm" />}
    </span>
  );
}

function Titles({ blocks }: { blocks: SpeakerPreviewNamespace[] }) {
  const titles = blocks.flatMap((b) => b.titles_naming.map((t) => ({ ns: b.namespace, ...t })));
  if (titles.length === 0) return null;
  const citing = titles.filter((t) => t.can_retitle).reduce((n, t) => n + t.decisions_citing, 0);
  const retitled = titles.filter((t) => t.can_retitle).length;
  return (
    <section className="space-y-2">
      <SectionHeading level={3} label="Titles that name this person" />
      <ul className="space-y-1 text-sm">
        {titles.map((t) => (
          <li key={`${t.ns}/${t.source_uri}`}>
            “{t.title}” · {t.can_retitle ? "Would be retitled" : "Kept: Slack owns the channel name"}
          </li>
        ))}
      </ul>
      {citing > 0 && (
        <p className="text-sm">
          Retitling {plural(retitled, "document", "documents")} would mark{" "}
          {plural(citing, "other decision that cites", "other decisions that cite")} them “Source changed”.
        </p>
      )}
    </section>
  );
}

function Decisions({ blocks }: { blocks: SpeakerPreviewNamespace[] }) {
  const quoting = blocks.flatMap((b) => b.decisions_quoting);
  const naming = blocks.flatMap((b) => b.decisions_naming);
  const outside = blocks.reduce((n, b) => n + b.decisions_outside_scope, 0);
  const mentions = blocks.reduce((n, b) => n + b.mentions, 0);
  const kept = quoting.filter((q) => q.frozen).length;
  if (!quoting.length && !naming.length && !outside && !mentions) return null;
  return (
    <section className="space-y-1 text-sm">
      {quoting.length > 0 && (
        <p>
          {plural(quoting.length, "decision quotes", "decisions quote")} this person; an erasure would delete{" "}
          {quoting.length === 1 ? "it" : "them"}
          {kept > 0 ? `, ${kept.toLocaleString()} of them kept by a person` : ""}.
        </p>
      )}
      {outside > 0 && (
        <p>
          {plural(outside, "decision that quotes or names", "decisions that quote or name")} this person{" "}
          {outside === 1 ? "is" : "are"} in namespaces you don't administer: only an org admin's erasure can change{" "}
          {outside === 1 ? "it" : "them"}.
        </p>
      )}
      {naming.length > 0 && (
        <p>
          {plural(naming.length, "decision names", "decisions name")} this person without quoting them; an erasure keeps
          them unless asked to delete them too.
        </p>
      )}
      {mentions > 0 && (
        <p>
          {plural(mentions, "mention", "mentions")} by other speakers stay: an erasure never removes what others said.
        </p>
      )}
    </section>
  );
}
