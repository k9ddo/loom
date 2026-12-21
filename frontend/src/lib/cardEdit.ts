// A source card as its namespace admin edits it in the Edit card dialog: the stored card,
// the draft the fields hold, and the change a save sends. Pure: no request, no view.
import type { SourceCardSummary } from "../api/catalog";
import type { KnowledgeSourceUpdateChanges } from "../api/knowledgeSources";
import { EXAMPLES_MAX } from "./catalogCard";
import { preferredEntries } from "./sourceArchive";

/** The card's text fields as stored, each with its empty value for none. */
export interface StoredCard {
  description: string;
  tags: string[];
  authority: string;
  examples: unknown[];
  archived_on: string;
  preferred: string[];
  item_descriptions: Readonly<Record<string, string>>;
  item_tags: Readonly<Record<string, readonly string[]>>;
}

/** What the fields hold: the examples as JSON text, the replacements and each item's
 *  tags as typed, and only the items the admin edited. */
export interface CardDraft {
  description: string;
  tags: string[];
  authority: string;
  examples: string;
  archived_on: string;
  preferred: string;
  item_descriptions: Record<string, string>;
  item_tags: Record<string, string>;
}

/** The stored card of an inspect answer; an absent card reads as an empty one. */
export function storedCard(card: Partial<SourceCardSummary> | null | undefined): StoredCard {
  return {
    description: card?.description ?? "",
    tags: card?.tags ?? [],
    authority: card?.authority ?? "unrated",
    examples: card?.examples ?? [],
    archived_on: card?.lifecycle?.archived_on ?? "",
    preferred: card?.lifecycle?.preferred ?? [],
    item_descriptions: card?.item_descriptions ?? {},
    item_tags: card?.item_tags ?? {},
  };
}

/** The examples as their editor shows them: an indented JSON list, "" for none. */
export function examplesText(examples: readonly unknown[]): string {
  return examples.length ? JSON.stringify(examples, null, 2) : "";
}

/** The fields' first values: the card as stored. */
export function draftOf(stored: StoredCard): CardDraft {
  return {
    description: stored.description,
    tags: [...stored.tags],
    authority: stored.authority,
    examples: examplesText(stored.examples),
    archived_on: stored.archived_on,
    preferred: stored.preferred.join(", "),
    item_descriptions: {},
    item_tags: {},
  };
}

/** An item's tags as typed: comma-separated, trimmed, once each, none empty. */
export const typedTags = preferredEntries;

// The tokens of JSON text, each matched where the scan stands (sticky).
const JSON_STRING = /"(?:[^"\\\u0000-\u001f]|\\(?:["\\/bfnrt]|u[0-9a-fA-F]{4}))*"/y;
const JSON_NUMBER = /-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/y;
const JSON_WORD = /true|false|null/y;

/** Where JSON text stops parsing: the index of the first character no JSON value can hold
 *  there, the text's length when it ends early. The engine's message names no place for
 *  every error, so the text is scanned here, once a parse failed. */
function jsonStop(text: string): number {
  let i = 0;
  const skip = () => {
    while (i < text.length && " \t\n\r".includes(text[i])) i++;
  };
  const token = (re: RegExp): boolean => {
    re.lastIndex = i;
    const m = re.exec(text);
    if (m) i += m[0].length;
    return m !== null;
  };
  const value = (): boolean => {
    skip();
    const open = text[i] ?? "";
    if (open !== "{" && open !== "[")
      return token(open === '"' ? JSON_STRING : /[-\d]/.test(open) ? JSON_NUMBER : JSON_WORD);
    const close = open === "{" ? "}" : "]";
    i++;
    skip();
    if (text[i] === close) {
      i++;
      return true;
    }
    for (;;) {
      if (open === "{") {
        skip();
        if (!token(JSON_STRING)) return false;
        skip();
        if (text[i] !== ":") return false;
        i++;
      }
      if (!value()) return false;
      skip();
      const next = text[i];
      if (next !== "," && next !== close) return false;
      i++;
      if (next === close) return true;
    }
  };
  if (value()) skip();
  return i;
}

/** "line 3, column 2" of the character at `index` of `text`. */
function place(text: string, index: number): string {
  const before = text.slice(0, index).split("\n");
  return `line ${before.length}, column ${before[before.length - 1].length + 1}`;
}

/** The examples the editor's text holds: a JSON list of at most EXAMPLES_MAX objects
 *  ("" is none), else why not, with the line and column of a parse error. The server
 *  checks each entry. */
export function parseExamplesText(text: string): { examples: unknown[] } | { error: string } {
  if (!text.trim()) return { examples: [] };
  let found: unknown;
  try {
    found = JSON.parse(text);
  } catch {
    return { error: `Examples are not valid JSON at ${place(text, jsonStop(text))}.` };
  }
  if (!Array.isArray(found) || found.some((e) => typeof e !== "object" || e === null || Array.isArray(e)))
    return { error: 'Examples are a JSON list of objects, such as [{"query": "…"}].' };
  if (found.length > EXAMPLES_MAX) return { error: `At most ${EXAMPLES_MAX} examples.` };
  return { examples: found };
}

const sameList = (a: readonly string[], b: readonly string[]) =>
  a.length === b.length && a.every((entry, i) => entry === b[i]);

/** The fields of `draft` that differ from `stored`, as one card change: an emptied
 *  description or date is sent as "", emptied tags as [], and an item's emptied
 *  description or tags as "" or [], which removes its entry. `problem` is why the draft
 *  cannot be sent (examples that do not parse); the change is then empty. */
export function cardChanges(
  stored: StoredCard,
  draft: CardDraft,
): { changes: KnowledgeSourceUpdateChanges; problem: string } {
  const parsed = parseExamplesText(draft.examples);
  if ("error" in parsed) return { changes: {}, problem: parsed.error };
  const preferred = preferredEntries(draft.preferred);
  const items = Object.entries(draft.item_descriptions).filter(
    ([key, text]) => text !== (stored.item_descriptions[key] ?? ""),
  );
  const itemTags = Object.entries(draft.item_tags)
    .map(([key, typed]) => [key, typedTags(typed)] as const)
    .filter(([key, tags]) => !sameList(tags, stored.item_tags[key] ?? []));
  return {
    problem: "",
    changes: {
      ...(draft.description !== stored.description && { description: draft.description }),
      ...(!sameList(draft.tags, stored.tags) && { tags: draft.tags }),
      ...(draft.authority !== stored.authority && { authority: draft.authority }),
      ...(JSON.stringify(parsed.examples) !== JSON.stringify(stored.examples) && { examples: parsed.examples }),
      ...(draft.archived_on !== stored.archived_on && { archived_on: draft.archived_on }),
      ...(!sameList(preferred, stored.preferred) && { preferred_sources: preferred }),
      ...(items.length > 0 && { item_descriptions: Object.fromEntries(items) }),
      ...(itemTags.length > 0 && { item_tags: Object.fromEntries(itemTags.map(([k, t]) => [k, [...t]])) }),
    },
  };
}

/** The stored card once the server applied `changes` but `ignored`: what the next save
 *  compares against. */
export function afterSave(
  stored: StoredCard,
  changes: KnowledgeSourceUpdateChanges,
  ignored: readonly string[] = [],
): StoredCard {
  const took = (field: keyof KnowledgeSourceUpdateChanges) => field in changes && !ignored.includes(field);
  return {
    description: took("description") ? (changes.description ?? "") : stored.description,
    tags: took("tags") ? (changes.tags ?? []) : stored.tags,
    authority: took("authority") ? (changes.authority ?? "unrated") : stored.authority,
    examples: took("examples") ? (changes.examples ?? []) : stored.examples,
    archived_on: took("archived_on") ? (changes.archived_on ?? "") : stored.archived_on,
    preferred: took("preferred_sources") ? (changes.preferred_sources ?? []) : stored.preferred,
    item_descriptions: took("item_descriptions")
      ? withoutEmpty({ ...stored.item_descriptions, ...changes.item_descriptions })
      : stored.item_descriptions,
    item_tags: took("item_tags") ? withoutEmpty({ ...stored.item_tags, ...changes.item_tags }) : stored.item_tags,
  };
}

/** A map without the entries a save removed ("" or []). */
function withoutEmpty<V extends string | readonly string[]>(map: Record<string, V>): Record<string, V> {
  return Object.fromEntries(Object.entries(map).filter(([, v]) => v.length > 0));
}
