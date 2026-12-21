/** The trust word of a document: its open marks counted by class, worst first, then the
 *  repositories it tracks that were not checked, else its stewardship state. A mark of class
 *  `back` (every open part returned to its anchored text) is counted in no word. Pure: the
 *  Library row, the document view's jump list and the Repositories card all compose it here. */
import type { CheckStateOut, KnowledgeEntry, MarkOut, PartOut, TrustClass } from "../api/knowledge";
import { docsText, type DocsTextKey, linkedName } from "./docsText";
import { STATE_LABEL, stateTone } from "./stewardship";

export type TrustTone = "warning" | "neutral" | "info";

export interface TrustPart {
  text: string;
  tone: TrustTone;
}

/** The counted classes, worst first: the order of every trust word. */
const COUNTED: readonly { trust: Exclude<TrustClass, "back">; key: DocsTextKey; tone: TrustTone }[] = [
  { trust: "possibly_stale", key: "ui.trust.possibly_stale", tone: "warning" },
  { trust: "code_changed_body", key: "ui.trust.code_changed_body", tone: "neutral" },
  { trust: "code_moved", key: "ui.trust.code_moved", tone: "neutral" },
];

/** A mark's class; a server that serves no class counts every mark as possibly stale. */
export const trustOf = (mark: Pick<MarkOut, "trust">): TrustClass => mark.trust ?? "possibly_stale";

/** The open marks' words, worst first, a class with no mark left out. */
export function markWords(marks: readonly Pick<MarkOut, "trust">[]): TrustPart[] {
  return COUNTED.flatMap(({ trust, key, tone }) => {
    const n = marks.filter((m) => trustOf(m) === trust).length;
    return n ? [{ text: docsText(key, { n: String(n) }), tone }] : [];
  });
}

/** How many open marks are back to their anchored text: named apart, counted in no word. */
export const backCount = (marks: readonly Pick<MarkOut, "trust">[]) =>
  marks.filter((m) => trustOf(m) === "back").length;

/** The words of a row: its marks', then one per reason a repository it tracks is not
 *  checked (`reason_text` as served, which is "" for a checked one), else the stewardship
 *  state of a stewarded document, else none. */
export function trustWord(
  row: Pick<KnowledgeEntry, "marks" | "tracks_code_in">,
  checked: readonly CheckStateOut[],
  stewardshipState: string | null,
): TrustPart[] {
  const tracked = new Set(row.tracks_code_in ?? []);
  const reasons = new Set(checked.flatMap((c) => (tracked.has(c.repo) && c.reason_text ? [c.reason_text] : [])));
  const words = [
    ...markWords(row.marks ?? []),
    ...[...reasons].map((reason_text) => ({
      text: docsText("ui.trust.not_checked", { reason_text }),
      tone: "warning" as const,
    })),
  ];
  if (words.length || !stewardshipState) return words;
  const label = STATE_LABEL[stewardshipState];
  return label ? [{ text: label, tone: stateTone(stewardshipState) }] : [];
}

/** The checks of a list's pages: each repository once, a later page's check standing. */
export function mergeChecks(read: readonly CheckStateOut[], page: readonly CheckStateOut[]): CheckStateOut[] {
  const byRepo = new Map(read.map((c) => [c.repo, c]));
  for (const c of page) byRepo.set(c.repo, c);
  return [...byRepo.values()];
}

/** The words as one line, as a title or an accessible name reads them. */
export const trustText = (parts: readonly TrustPart[]) => parts.map((p) => p.text).join(" · ");

/** A mark's class label: the callout's badge and the jump list's entry. */
export function trustLabel(mark: Pick<MarkOut, "trust" | "cause">): string {
  const trust = trustOf(mark);
  if (trust === "back") return docsText(mark.cause === "source" ? "ui.label.back_source" : "ui.label.back");
  return docsText(`ui.label.${trust}`);
}

/** The tone of a mark's label: only a possibly stale mark warns. */
export const markTone = (mark: Pick<MarkOut, "trust">): TrustTone =>
  trustOf(mark) === "possibly_stale" ? "warning" : "neutral";

// An anchor's states, and a vocabulary code ref's (`current`, `renamed`) in the same words.
const STATE_WORD: Record<string, DocsTextKey> = {
  fresh: "ui.state.fresh",
  current: "ui.state.fresh",
  moved: "ui.state.moved",
  renamed: "ui.state.renamed",
  changed: "ui.state.changed",
  missing: "ui.state.missing",
  pending: "ui.state.pending",
  unresolved: "ui.state.unresolved",
  returned: "ui.state.returned",
  revised: "ui.state.revised",
  deleted: "ui.state.deleted",
  gone: "ui.state.gone",
};

/** An anchor's or a part's state in words; a state this build does not know, as served. */
export const stateWord = (state: string) => (STATE_WORD[state] ? docsText(STATE_WORD[state]) : state);

/** A mark's parts that are still open. */
export const openParts = (mark: Pick<MarkOut, "parts">): PartOut[] => (mark.parts ?? []).filter((p) => !p.closed);

/** True when every open part names code that is gone or never resolved: the only mark a
 *  confirm can mute without hiding another change. */
export function onlyMissing(mark: Pick<MarkOut, "parts">): boolean {
  const open = openParts(mark);
  return open.length > 0 && open.every((p) => p.state === "missing" || p.state === "unresolved");
}

/** A part as a confirm lists it: its declaration, or the source it names when the caller
 *  reads it, its state and the kind of change. A source is named and its `returned` worded
 *  as Built from does on the page of namespace `pageNs` (the state word is a code anchor's). */
export function partLine(p: PartOut, pageNs: string): string {
  const change = p.change_kind ? docsText(`ui.change.${p.change_kind}`) : "";
  if (!p.source) return [p.declared || p.key, stateWord(p.state), change].filter(Boolean).join(" · ");
  const state = p.state === "returned" ? docsText("ui.links.state.returned") : stateWord(p.state);
  return [p.source.readable && linkedName(p.source, pageNs), state, change].filter(Boolean).join(" · ");
}

/** An anchor as written, with the frontmatter key that declared it. */
export const declaration = (p: Pick<PartOut, "declared" | "declared_in" | "key">) =>
  p.declared_in ? `${p.declared_in}: ${p.declared}` : p.declared || p.key;
