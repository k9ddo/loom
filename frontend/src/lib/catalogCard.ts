// A catalogue card in words, as the Library's Catalogue tab, a source's Overview and the
// Edit card dialog show it. Pure: no request, no view. Every value is the one the server
// sent: an admin's spend, rate and lint show only when the answer carries them, so what a
// viewer sees is what the API answers them.
import type { CatalogCard, ClockView, ClocksView, CostView, KnowledgeCatalogOutput, PushedSet } from "../api/catalog";
import { fmtDuration } from "./duration";
import { kindLabel } from "./knowledgeSources";
import { stateWords } from "./sourceHealthWords";
import { rungText, rungWords, wordLine } from "./sourceContract";
import { usd } from "./usd";

/** A code's label and what it means, the label's title. */
export interface Worded {
  word: string;
  title: string;
}

/** The items a card lists before "Show all". */
export const ITEMS_SHOWN = 10;

/** The tiers of a source's computed mode, each to a word and what it means. */
export const TIER_WORDS: Readonly<Record<string, Worded>> = {
  indexed_mirrored: {
    word: "Indexed, per reader",
    title: "Copies are indexed; each reader finds only the items they may read upstream.",
  },
  indexed_namespace: {
    word: "Indexed",
    title: "Copies are indexed for every reader of the namespace.",
  },
  rolling: { word: "Recent copies", title: "Only the documents of the rolling window are held." },
  cached: { word: "Cached", title: "Fetched when asked and kept for the cache time." },
  live: { word: "Live", title: "Fetched on every read; nothing is kept." },
  fetch_only: { word: "Fetch by address", title: "Read only when a document is asked for by its address." },
};

/** The states of a clock, each to a word and what it means. */
export const CLOCK_WORDS: Readonly<Record<string, Worded>> = {
  current: { word: "Current", title: "Within its bound." },
  behind: { word: "Behind", title: "Past its bound; copies are still served." },
  withheld: {
    word: "Withheld",
    title: "Past its bound; the copies it covers are left out of reads until it catches up.",
  },
  not_applicable: { word: "Does not apply", title: "This source has nothing this clock tracks." },
};

/** The four clocks in the order a card shows them, each with its label. */
export const CLOCKS: readonly (readonly [keyof ClocksView, string])[] = [
  ["content", "Content"],
  ["permissions", "Permissions"],
  ["discoverability", "Discoverability"],
  ["deletion", "Deletion"],
];

/** A card's type in words. */
export const TYPE_WORDS: Readonly<Record<string, string>> = {
  source: "source",
  repository_set: "repository set",
  registration: "registration",
};

/** Each capability word a source declares, as its card labels it. */
export const WORD_LABELS: Readonly<Record<string, string>> = {
  listing: "Listing",
  search: "Search",
  revisions: "Revisions",
  removal_evidence: "Removal evidence",
  subscriptions: "Change notices",
  list_changes: "List changes",
  complete_enumeration: "Complete listing",
  document_permissions: "Document permissions",
  identities: "Identities",
  service_auth: "Service sign-in",
  live_ops: "Live operations",
  relations: "Relations",
  facets: "Facets",
};

/** The grades an admin gives a source, each to its label and what it tells a reader. */
export const AUTHORITY_WORDS: Readonly<Record<string, Worded>> = {
  primary: { word: "Primary", title: "The record itself: other sources quote it." },
  authoritative: { word: "Authoritative", title: "Maintained by the owners of what it describes." },
  corroborating: { word: "Corroborating", title: "Backs up a primary or authoritative source." },
  unrated: { word: "Not rated", title: "No grade is set." },
};

/** Each lint rule in words; the rule id shows beside them. */
export const ADVICE_WORDS: Readonly<Record<string, string>> = {
  too_long: "Longer than the field takes",
  control_chars: "Holds a hidden or control character",
  registry_name: "Names an operation; describe the data instead",
  loom_word: "Names a tool; describe the data instead",
  foreign_url: "Links to a host the source does not read",
  agent_phrase: "Addresses agents; describe the data instead",
  tag_syntax: "Not a tag of the form prefix:value",
  reserved_prefix: "Uses a prefix Loom sets on copies itself",
  imperative: "Opens with an instruction; describe the data instead",
  missing_holds: "Does not say what the source holds",
  missing_date_meaning: "Does not say what its dates mean",
  missing_limits: "Does not say where it stops",
};

/** The words of each card field the Edit card dialog sends, for a save a server a release
 *  behind ignored. */
export const CARD_FIELD_LABELS: Readonly<Record<string, string>> = {
  description: "the description",
  tags: "tags",
  authority: "the authority grade",
  examples: "examples",
  archived_on: "the Archived on date",
  preferred_sources: "preferred sources",
  item_descriptions: "item descriptions",
  item_tags: "item tags",
};

// The card's bounds and tag shape, as the server checks them
// (server/knowledge/domain/catalog_card.py); the server's answer decides.
export const DESCRIPTION_MAX = 500;
export const ITEM_DESCRIPTION_MAX = 300;
export const TAGS_MAX = 8;
export const EXAMPLES_MAX = 5;
export const TAG_RE = /^[a-z0-9][a-z0-9._-]{0,30}:[^\s,]{1,100}$/;
/** The prefixes Loom writes on a source's copies itself: an admin never sets one. */
export const RESERVED_PREFIXES = [
  "source:",
  "source-kind:",
  "source-id:",
  "repo:",
  "repository:",
  "label:",
  "state:",
  "channel:",
  "path:",
  "author:",
  "created:",
];
const RESERVED_PREFIX_START = "prop-";
/** The item types whose copies carry their item's key, so an item's tags reach them. */
export const TAGGABLE_ITEM_TYPES = ["channel"];

/** Why the server would refuse `tag`; "" for a tag it takes. */
export function tagProblem(tag: string): string {
  if (!TAG_RE.test(tag)) return "A tag is prefix:value, such as team:billing.";
  const prefix = tag.slice(0, tag.indexOf(":") + 1);
  if (RESERVED_PREFIXES.includes(prefix) || prefix.startsWith(RESERVED_PREFIX_START))
    return `Loom sets ${prefix} itself.`;
  return "";
}

/** Whether an item of `key` (`<type>:<id>`) takes tags. */
export function taggable(key: string): boolean {
  return TAGGABLE_ITEM_TYPES.includes(key.slice(0, key.indexOf(":")));
}

/** A code's words: null for no code, the code itself (with no title) for one this build
 *  has no words for. */
export function wordsOf(words: Readonly<Record<string, Worded>>, code: string | null): Worded | null {
  if (code === null) return null;
  return Object.hasOwn(words, code) ? words[code] : { word: code, title: "" };
}

/** A lint rule's words; one this build has none for reads as its id. */
export function adviceWords(rule: string): string {
  return Object.hasOwn(ADVICE_WORDS, rule) ? ADVICE_WORDS[rule] : rule;
}

/** What a card's first line shows: its name, its kind and its type as two labels (never
 *  `type:kind`, which reads as a tag), its mode (the words, and the printed rung as the
 *  title), its tier (none for a null tier), its state and its authority grade. */
export function cardHeadline(card: CatalogCard): {
  name: string;
  kind: string;
  type: string;
  mode: Worded | null;
  tier: Worded | null;
  state: string;
  authority: Worded | null;
} {
  const computed = card.mode?.computed;
  return {
    name: card.name,
    kind: kindLabel(card.kind),
    type: Object.hasOwn(TYPE_WORDS, card.type) ? TYPE_WORDS[card.type] : card.type,
    mode: computed ? { word: rungWords(computed), title: rungText(computed) } : null,
    tier: wordsOf(TIER_WORDS, card.quality_tier),
    state: stateWords(card.state),
    authority: wordsOf(AUTHORITY_WORDS, card.authority),
  };
}

/** One clock's line: "<Clock>: <word> · at <time> · within <bound>". `at` is the time to
 *  show (a list time; null shows "—"); `within` is "" for no bound, and a clock that does
 *  not apply shows neither. */
export function clockLine(
  label: string,
  view: ClockView,
): { label: string; word: string; title: string; at: string | null; applies: boolean; within: string } {
  const { word, title } = wordsOf(CLOCK_WORDS, view.state) ?? { word: view.state, title: "" };
  const applies = view.state !== "not_applicable";
  return {
    label,
    word,
    title,
    at: view.at,
    applies,
    within: applies && view.bound_s > 0 ? `within ${fmtDuration(view.bound_s * 1000)}` : "",
  };
}

/** The capability words a card's source declares, each as "<label>: <state>", in the
 *  server's order; a word it does not declare has no line. */
export function wordLines(capabilities: CatalogCard["capabilities"]): string[] {
  return Object.entries(capabilities)
    .filter(([, view]) => view.declared || view.proven)
    .map(([word, view]) => `${Object.hasOwn(WORD_LABELS, word) ? WORD_LABELS[word] : word}: ${wordLine(view)}`);
}

/** The lines of the clocks the answer carries, in their fixed order; a clock left out has
 *  no line. */
export function clockLines(clocks: ClocksView | null): ReturnType<typeof clockLine>[] {
  return CLOCKS.flatMap(([key, label]) => {
    const view = clocks?.[key];
    return view ? [clockLine(label, view)] : [];
  });
}

/** What a namespace admin reads when a mirrored source's copies' spend is left out. */
export const MIRRORED_SPEND_NOTE = "Mirrored copies' spend is shown to platform admins only.";

/** "Last 30 days: $0.42 embedding, $0.10 extraction". */
export function costLine(cost: CostView): string {
  return `Last ${cost.window_days} days: ${usd(cost.embedding_usd)} embedding, ${usd(cost.extraction_usd)} extraction`;
}

/** The warning of a card whose examples found nothing or whose fields are gone; "" when
 *  neither. An admin (the answer carries `card_lint`) reads each failing example and
 *  missing field; anyone else the counts alone. */
export function probeLine(card: Pick<CatalogCard, "probe" | "missing_fields">, admin: boolean): string {
  const failed = (card.probe?.failing ? card.probe.examples : []).filter((e) => e.outcome === "no_hit");
  const missing = card.missing_fields;
  if (!failed.length && !missing.length) return "";
  if (admin)
    return [
      ...failed.map((e) => `Example ${e.example + 1} found nothing (${e.reason || e.outcome})`),
      ...missing.map((f) => `field ${f} is no longer provided`),
    ].join("; ");
  const parts = failed.length ? [`${failed.length} of ${card.probe?.examples.length ?? 0} examples found nothing`] : [];
  if (missing.length)
    parts.push(missing.length === 1 ? "1 field no longer provided" : `${missing.length} fields no longer provided`);
  return parts.join("; ");
}

/** The rest of each `summary` line that names this card: "follows 500 channels". */
export function summaryFor(card: Pick<CatalogCard, "namespace" | "name">, summary: readonly string[]): string[] {
  const head = `${card.namespace}/${card.name}: `;
  return summary.filter((line) => line.startsWith(head)).map((line) => line.slice(head.length));
}

/** The pages of one read as one catalogue: each card once, a later page's `continued`
 *  header adding its items and waiting channels to the card an earlier page served. */
export function mergeCatalog(pages: readonly KnowledgeCatalogOutput[]): {
  sources: CatalogCard[];
  repositorySets: CatalogCard[];
  pushedSets: PushedSet[];
  summary: string[];
  lintIgnored: boolean;
} {
  const merge = (cards: CatalogCard[]) => {
    const byKey = new Map<string, CatalogCard>();
    for (const card of cards) {
      const key = `${card.type}\u0000${card.namespace}\u0000${card.name}`;
      const held = byKey.get(key);
      if (!held) byKey.set(key, { ...card, continued: undefined });
      else
        byKey.set(key, {
          ...held,
          items: [...held.items, ...card.items],
          pending_notice: [...held.pending_notice, ...card.pending_notice],
        });
    }
    return [...byKey.values()];
  };
  return {
    sources: merge(pages.flatMap((p) => p.sources)),
    repositorySets: merge(pages.flatMap((p) => p.repository_sets)),
    pushedSets: pages.flatMap((p) => p.pushed_sets),
    summary: pages.flatMap((p) => p.summary),
    lintIgnored: pages.some((p) => (p.ignored_args ?? []).includes("lint")),
  };
}
