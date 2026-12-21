// The `knowledge.catalog` client: each source's card, read by the Library's Catalogue tab,
// a source's Overview and the Edit card dialog. Imported by path, not through the `api.ts`
// barrel, so only those lazy chunks carry it.
//
// Each interface mirrors the server model of the same name (server/knowledge/api/
// models_catalog.py) field for field: `tests/unit/test_catalog_wire_fixture.py` compares
// the names, and `catalog.fixture.json`, which that test writes from the server models,
// type-checks against them (`catalog.test.ts`). A code a later server may add (a state, a
// tier, an outcome) is typed `string`, and the dashboard shows one it has no words for as
// itself.
import { post } from "../api";
import type { Identity } from "../api";
import type { KnowledgeSourceRate } from "../lib/knowledgeSources";

type Scope = Pick<Identity, "org" | "namespace">;

/** The most pages one read follows: a longer catalogue is listed with `loom sources catalog`. */
export const CATALOG_MAX_PAGES = 20; // not a setting: the default reply budget reads a namespace in one page

export interface WordView {
  declared: boolean;
  proven: boolean;
  proven_at: string | null;
  /** Why it is unproven; "" when proven, and always "" for anyone but an admin. */
  reason: string;
}

/** A rung of the mode ladder: `none`, `live`, `cache` (with `ttl_s`), `rolling` (with
 *  `days`) or `index`. */
export interface RungView {
  name: string;
  days: number | null;
  ttl_s: number | null;
}

export interface ModeView {
  computed: RungView;
  capability_ceiling: RungView;
  terms_ceiling: RungView;
  admin_choice: RungView | null;
  missing: string[];
}

/** One clock: when its evidence was last seen, the seconds it may lag and its state
 *  (`current`, `behind`, `withheld`, `not_applicable`), judged against that bound. */
export interface ClockView {
  at: string | null;
  bound_s: number;
  state: string;
}

/** The four clocks; a clock the server does not show this caller is null. */
export interface ClocksView {
  content: ClockView | null;
  permissions: ClockView | null;
  discoverability: ClockView | null;
  deletion: ClockView | null;
}

export interface DataSetView {
  name: string;
  mode: ModeView;
}

export interface CatalogItem {
  key: string;
  name: string;
  /** `full`, or `name_only` for an admin whom a mirrored item's access lists do not admit. */
  visibility: string;
  follow_state: string;
  confirmation: string;
  /** A mirrored item's access listing: `fresh`, `stale` or `unknown`; "" otherwise. */
  listing_state: string;
  description: string | null;
  tags: string[];
  documents: number | null;
  oldest_at: string | null;
  newest_at: string | null;
  content_state: string | null;
}

/** A channel waiting for its notice. */
export interface PendingItem {
  namespace: string;
  source: string;
  item_key: string;
  name: string;
  private: boolean;
  pending_since: string | null;
  age_s: number | null;
}

/** One example's last run: `ok`, `no_hit` (it found nothing) or `unknown`. */
export interface ExampleResult {
  example: number;
  outcome: string;
  reason: string;
}

export interface ProbeView {
  ran_at: string;
  failing: boolean;
  examples: ExampleResult[];
}

/** A question the source answers, which the catalogue runs as a plain reader. */
export interface CardExample {
  query: string;
  tags: string[];
  fields: string[];
}

/** A card's archive: `archived` from `archived_on` on, `current` before it; `preferred`
 *  holds only the replacements the caller can read, as `namespace/name`. */
export interface CardLifecycle {
  status: string;
  archived_on: string | null;
  preferred: string[];
}

/** A source's spend over `window_days`, to a namespace admin. */
export interface CostView {
  embedding_usd: number;
  extraction_usd: number;
  /** False when the spend on a mirrored source's copies is left out: a platform admin's. */
  includes_mirrors: boolean;
  window_days: number;
}

/** A lint finding on a card's text: `refuse` keeps it from being saved or served, `advise`
 *  does not. */
export interface CardLintFinding {
  rule: string;
  action: string;
  field: string;
  detail: string;
}

/** A source's card as `knowledge.source.list`, `.inspect` and a card write answer it. The
 *  item maps are inspect's and a write's, to a namespace admin; `card_lint` a namespace
 *  admin's. */
export interface SourceCardSummary {
  description: string | null;
  tags: string[];
  item_descriptions: Record<string, string> | null;
  item_tags: Record<string, string[]> | null;
  card_lint: CardLintFinding[] | null;
  authority: string;
  tags_pending: boolean | null;
  examples: CardExample[];
  lifecycle: CardLifecycle | null;
}

export interface CatalogCard {
  /** `source`, `repository_set` or `registration`. */
  type: string;
  name: string;
  namespace: string;
  kind: string;
  engine: string;
  authority: string;
  owner: string;
  /** How current its copies are: `current`, `behind`, `not_syncing`, `paused`, `unknown`. */
  state: string;
  description: string | null;
  tags: string[];
  date_kind: string;
  documents: number | null;
  facet_prefixes: string[];
  mode: ModeView | null;
  quality_tier: string | null;
  capabilities: Record<string, WordView>;
  clocks: ClocksView | null;
  data_sets: DataSetView[];
  items: CatalogItem[];
  pending_notice: PendingItem[];
  tags_pending: boolean | null;
  lifecycle: CardLifecycle | null;
  card_lint: CardLintFinding[] | null;
  examples: CardExample[];
  probe: ProbeView | null;
  missing_fields: string[];
  /** A namespace admin's alone, as are `cost_30d` and `card_lint`: the tab shows what the
   *  server sent and computes none of them. */
  rate: KnowledgeSourceRate | null;
  cost_30d: CostView | null;
  /** The header of a card an earlier page served, carrying this page's items of it. */
  continued?: boolean;
}

export interface PushedSet {
  namespace: string;
  tag: string;
  documents: number;
  newest_at: string | null;
}

/** One page of `knowledge.catalog`. */
export interface KnowledgeCatalogOutput {
  sources: CatalogCard[];
  repository_sets: CatalogCard[];
  pushed_sets: PushedSet[];
  /** One line a source whose items are not listed one by one: `<namespace>/<name>: …`. */
  summary: string[];
  next: { arguments: Record<string, unknown> } | null;
  ignored_args?: string[] | null;
}

/** Every page `body` reads, in the server's order, following `next.cursor` up to
 *  CATALOG_MAX_PAGES; `cut` when the last page read still had a `next`. */
async function pages(
  body: Record<string, unknown>,
  signal?: AbortSignal,
): Promise<{ pages: KnowledgeCatalogOutput[]; cut: boolean }> {
  const read: KnowledgeCatalogOutput[] = [];
  let cursor: unknown = null;
  do {
    const page = await post<KnowledgeCatalogOutput>(
      "/v1/knowledge.catalog",
      cursor ? { ...body, cursor } : body,
      signal,
    );
    read.push(page);
    cursor = page.next?.arguments.cursor;
  } while (typeof cursor === "string" && cursor && read.length < CATALOG_MAX_PAGES);
  return { pages: read, cut: typeof cursor === "string" && !!cursor };
}

/** The namespace's whole catalogue, each card complete (no `fields`). `lint` asks for the
 *  findings, which the server answers a namespace admin alone. */
export function readCatalog(
  scope: Scope,
  opts: { lint: boolean; signal?: AbortSignal },
): Promise<{ pages: KnowledgeCatalogOutput[]; cut: boolean }> {
  return pages({ org: scope.org, namespace: scope.namespace, lint: opts.lint }, opts.signal);
}

/** One source's items as its card serves them, in server order, for the Edit card dialog.
 *  A read that names one source lists every confirmed channel a follow-mode source follows;
 *  a channel still waiting for its notice is no item. */
export async function readSourceItems(
  scope: Scope,
  name: string,
  opts: { signal?: AbortSignal } = {},
): Promise<{ items: CatalogItem[]; cut: boolean }> {
  const read = await pages(
    { org: scope.org, namespace: scope.namespace, sources: [name], fields: ["items"], include_items: true },
    opts.signal,
  );
  return {
    items: read.pages.flatMap((p) => p.sources.filter((c) => c.name === name).flatMap((c) => c.items)),
    cut: read.cut,
  };
}

/** One source's clocks and mode (which carries its tier), for its Overview; null when the
 *  server sends no card of it. */
export async function readCardClocks(
  scope: Scope,
  name: string,
  opts: { signal?: AbortSignal } = {},
): Promise<CatalogCard | null> {
  const page = await post<KnowledgeCatalogOutput>(
    "/v1/knowledge.catalog",
    {
      org: scope.org,
      namespace: scope.namespace,
      sources: [name],
      fields: ["clocks", "mode"],
      include_items: false,
    },
    opts.signal,
  );
  return page.sources.find((c) => c.name === name && !c.continued) ?? null;
}
