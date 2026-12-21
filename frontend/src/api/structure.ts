// A namespace's declared structure: typed-record schemas and their records, the profile
// schema, the graph's ontology and the category registry.
import { post } from "../api";
import type { Coverage, Identity, RequestOpts } from "../api";
import { docsText } from "../lib/docsText";
import { ApiError } from "../lib/errors";
import { requireApplied } from "../lib/notApplied";
import { wait } from "../lib/wait";

type Scope = Pick<Identity, "org" | "namespace">;
const scope = (id: Scope) => ({ org: id.org, namespace: id.namespace });

// ===== Record schemas =====

export type SchemaFieldType = "string" | "number" | "integer" | "boolean";

export interface SchemaField {
  name: string;
  type: SchemaFieldType;
  required: boolean;
  /** Part of the record's identity: a newer record with the same identity supersedes it. */
  identity: boolean;
}

/** Mirrors `server/memory/api/models_records.py::MemorySchemaSummary`. */
export interface RecordSchema {
  schema_id: string;
  name: string;
  description: string;
  /** `active`, `proposed` until an admin decides, or `rejected`. */
  status: string;
  fields: SchemaField[];
}

export async function listRecordSchemas(id: Scope, opts: RequestOpts = {}): Promise<{ schemas: RecordSchema[] }> {
  // 500 is the server's cap; the answer has no truncated flag, so a longer list is cut silently.
  return post("/v1/memory_schema.list", { ...scope(id), include_proposed: true, limit: 500 }, opts.signal);
}

export async function registerRecordSchema(
  id: Scope,
  name: string,
  description: string,
  fields: SchemaField[],
): Promise<{ name: string; status: string }> {
  return post("/v1/memory_schema.register", { ...scope(id), name, description, fields });
}

export async function decideRecordSchema(
  id: Scope,
  name: string,
  decision: "approve" | "reject",
): Promise<{ status: string; updated: boolean }> {
  return post("/v1/memory_schema.approve", { ...scope(id), name, decision });
}

// ===== Typed records =====

/** Mirrors `server/memory/api/models_records.py::MemoryRecordRow`. */
export interface TypedRecord {
  record_id: string;
  memory_key: string;
  record: Record<string, unknown>;
  status: string;
  valid_at: string | null;
  valid_to: string | null;
  /** Set only by a query at a time: when the version shown was recorded. */
  recorded_at?: string | null;
  /** Set only by a query at a time: `current`, `changed` or `deleted` since. */
  since?: string | null;
  /** Set only by a query with "About the date": `stated`, or `first_write` when the record
   *  states no date. */
  valid_basis?: string | null;
}

export const RECORD_LIMIT = 100;

/** The records of a schema: the active ones, or with a time the records of then.
 *  `known_as_of` is a record time and `as_of` a world time; an answer for a time carries
 *  `coverage`, and one without it is not an answer for the time asked. */
export async function queryRecords(
  id: Scope,
  schemaName: string,
  opts: RequestOpts & { known_as_of?: string | null; as_of?: string | null } = {},
): Promise<{ rows: TypedRecord[]; truncated: boolean; coverage?: Coverage | null }> {
  return post(
    "/v1/memory.record.query",
    {
      ...scope(id),
      schema_name: schemaName,
      limit: RECORD_LIMIT,
      ...(opts.known_as_of ? { known_as_of: opts.known_as_of } : {}),
      ...(opts.as_of ? { as_of: opts.as_of } : {}),
    },
    opts.signal,
  );
}

export async function recordHistory(
  id: Scope,
  recordId: string,
  opts: RequestOpts = {},
): Promise<{ rows: TypedRecord[] }> {
  return post("/v1/memory.record.history", { ...scope(id), record_id: recordId }, opts.signal);
}

/** Mirrors `server/memory/api/models_records.py::MemoryRecordConflictRow`. */
export interface RecordConflict {
  memory_key: string;
  field_name: string;
  prior_value: unknown;
  incoming_value: unknown;
  /** The record the newer one superseded; its history holds what it said. */
  prior_record_id: string;
  incoming_record_id: string;
  detected_at: string | null;
}

export async function recordConflicts(
  id: Scope,
  schemaName: string,
  opts: RequestOpts = {},
): Promise<{ rows: RecordConflict[]; truncated: boolean }> {
  return post(
    "/v1/memory.record.conflicts",
    { ...scope(id), schema_name: schemaName, limit: RECORD_LIMIT },
    opts.signal,
  );
}

// ===== Profile schema =====

export interface ProfileSchema {
  found: boolean;
  json_schema: Record<string, unknown>;
  updated_by: string;
  updated_at: string | null;
}

export async function getProfileSchema(id: Scope, opts: RequestOpts = {}): Promise<ProfileSchema> {
  return post("/v1/profile_schema.get", scope(id), opts.signal);
}

export async function setProfileSchema(id: Scope, jsonSchema: Record<string, unknown>): Promise<ProfileSchema> {
  return post("/v1/profile_schema.set", { ...scope(id), json_schema: jsonSchema });
}

export async function clearProfileSchema(id: Scope): Promise<ProfileSchema> {
  return post("/v1/profile_schema.clear", scope(id));
}

// ===== Ontology =====

export type OntologyKind = "entity_type" | "relation_verb" | "attribute";

/** `seed`: Loom's vocabulary, not stored for the namespace; `namespace`: registered here. */
export type OntologyOrigin = "seed" | "namespace";

export type RelationAuthority = "" | "strong" | "lead";

export type RelationAttributeType = "keyword" | "enum" | "number" | "datetime" | "boolean" | "address";

export interface RelationAttribute {
  name: string;
  type: RelationAttributeType;
  /** The allowed values of an `enum` attribute; empty for any other type. */
  enum: string[];
  /** A link of the relation that leaves the attribute out is refused. */
  required: boolean;
}

/** What a relation verb says about links; memory verbs ignore them. */
export interface RelationFields {
  /** The relation's name read from the other end; "" for none. */
  inverse: string;
  /** "" (links stored as stated) or "<from type>-><to type>". */
  direction: string;
  authority_class: RelationAuthority;
  /** Endpoint types allowed at each end: item, item:<kind>, entity or entity:<kind>; [] allows any. */
  from_types: string[];
  to_types: string[];
  attributes: RelationAttribute[];
  /** Upstream spellings stored under this name. */
  aliases: string[];
}

/** Every relation field at its default: sent for a seed name, the seed relation's fields apply again. */
export const RELATION_DEFAULTS: RelationFields = {
  inverse: "",
  direction: "",
  authority_class: "",
  from_types: [],
  to_types: [],
  attributes: [],
  aliases: [],
};

/** The seed relations' names (server/identity/domain/relation_seed.py; tests/unit/test_relation_seed.py
 *  holds the two equal). A namespace entry of one of them can follow the seed again. */
export const SEED_RELATIONS: readonly string[] = [
  "references",
  "duplicate_of",
  "parent_of",
  "blocks",
  "fixes",
  "reverts",
  "backport_of",
  "caused_by",
  "mentions",
  "member_of",
  "moved_to",
];

export type OntologyStatus = "accepted" | "pending" | "tombstoned";

/** A code ref's state as the last check read it; `unresolved` is served to an admin only. */
export type RefState = "pending" | "current" | "renamed" | "changed" | "missing" | "unresolved";

/** The states that make a term possibly stale. */
export const STALE_STATES: ReadonlySet<RefState> = new Set(["renamed", "changed", "missing"]);

/** One code ref of an accepted term, in a repository the caller can read, with its state
 *  (`server/identity/api/models_namespace_catalog.py::_OntologyRef`). */
export interface OntologyRef {
  /** `<owner/name>:<path>[#<Symbol>]`. */
  ref: string;
  /** The same ref in id form, as `code_refs_declared` holds it. */
  declared: string;
  state: RefState;
  /** Where the code is now when it moved or was renamed, in the form of `ref`; "" otherwise. */
  now: string;
  /** A changed ref's kind of change; "" in any other state. */
  change: "" | "signature" | "members" | "columns";
  /** A stale ref's newest change commit, in full; "" otherwise. */
  commit: string;
  signature_before: string;
  signature_now: string;
  /** A members or columns change: the line of each direct member or column, before and now. */
  members_before: string[];
  members_now: string[];
  /** The ref's last confirmation; "" and null when it was never confirmed. */
  confirmed_by: string;
  confirmed_at: string | null;
  confirmed_note: string;
}

/** An entity kind's match key (`server/memory/domain/entity_kinds.py::MatchKeySpec`). */
export interface EntityMatchKey {
  name: string;
  /** An email-like contact identifier, stored as a person key; a person kind's only. */
  contact: boolean;
}

/** An entity kind's identity spec, on an entity type
 *  (`server/memory/domain/entity_kinds.py::EntitySpec`): patterns and field names, never a
 *  value. */
export interface EntitySpec {
  /** The RE2 pattern every key of the kind matches in full. */
  key_pattern: string;
  /** The record fields that hold display names. */
  names: string[];
  /** The verified keys records are joined by; each value is stored as a keyed hash. */
  match_keys: EntityMatchKey[];
  /** The attributes a tie between records is broken by. */
  context: string[];
  /** The other attributes that identify a record; nothing else is stored. */
  identity_attributes: string[];
  tie_rule: { context: string | null; window_s: number };
  /** The lowest name score a suggestion is made at, 0.5 to 1. */
  suggest_min_score: number;
  /** The kind's records are people. */
  person: boolean;
}

/** One refusal of a spec, as a 422 lists them in `refusals`: `field` is the spec's path
 *  (`entity.key_pattern`, `entity.match_keys[0]`, …). */
export interface EntitySpecRefusal {
  field: string;
  reason: string;
  message: string;
}

export interface OntologyEntry extends Partial<RelationFields> {
  kind: OntologyKind;
  name: string;
  /** `accepted`, `pending` until an admin accepts it, or `tombstoned` (retired or rejected). */
  status: OntologyStatus;
  description: string;
  /** A relation's or attribute's `one` or `many`; "" lets the seed list decide. */
  cardinality: string;
  /** "" for a seed entry. */
  created_by: string;
  /** 1970-01-01T00:00:00Z for a seed entry. */
  updated_at: string;
  /** Unset from a server a release behind, which lists the namespace's entries only. */
  origin?: OntologyOrigin;
  /** Operational facts agents are told in full with the term. */
  usage_notes: string;
  /** The code refs in repositories the caller can read, `<owner/name>:<path>[#<Symbol>]`. */
  code_refs: string[];
  /** The same refs in id form, `<repo_id>:<path>[#<Symbol>]`, in the same order: the form a
   *  kept ref is sent back in, since two repositories can share an owner/name. */
  code_refs_declared: string[];
  /** How many refs point into repositories the caller cannot read (never named). */
  code_refs_hidden: number;
  /** Set by `marked()`, not the server: the listing could not read every repository or
   *  grant, so the hidden count may hold refs a save would read and, unsent, drop. */
  code_refs_unread: boolean;
  /** A relation verb followed as a closure. */
  transitive: boolean;
  /** Tombstoned and never accepted: restored as pending, not accepted. */
  rejected: boolean;
  /** An accepted term's readable refs with their states, in the order of `code_refs`. Unset,
   *  as the two flags below, from a server that does not follow refs. */
  refs?: OntologyRef[];
  /** A ref is renamed, changed or missing since the term was accepted or last confirmed,
   *  a ref the caller cannot read included. */
  possibly_stale?: boolean;
  /** One of those refs is in a repository the caller cannot read: a confirm by them is
   *  refused. */
  stale_hidden?: boolean;
  /** An entity type's entity kind spec; null or unset when it has none, and unset from a
   *  server that predates entity kinds. */
  entity?: EntitySpec | null;
}

/** An entry with the vocabulary fields a server before them leaves out, at their defaults,
 *  so the page reads one shape while replicas of both builds serve. */
function served(e: Partial<OntologyEntry> & Pick<OntologyEntry, "kind" | "name" | "status">): OntologyEntry {
  return {
    description: "",
    cardinality: "",
    created_by: "",
    updated_at: "",
    aliases: [],
    usage_notes: "",
    code_refs: [],
    code_refs_declared: [],
    code_refs_hidden: 0,
    code_refs_unread: false,
    transitive: false,
    rejected: false,
    ...e,
  };
}

/** A listing answer's entries, each marked when the answer is degraded and hid some of its
 *  refs: every read whose terms the dialog can edit goes through here. */
function marked(r: { entries: OntologyEntry[]; degraded?: string[] }): OntologyEntry[] {
  const unread = Boolean(r.degraded?.length);
  return r.entries.map((e) => served({ ...e, code_refs_unread: unread && Boolean(e.code_refs_hidden) }));
}

/** Every term at every status, seed relations included, in the server's order (kind, then
 *  name): the view filters by status. */
export async function listOntology(id: Scope, opts: RequestOpts = {}): Promise<OntologyEntry[]> {
  const r = await post<{ entries: OntologyEntry[]; degraded?: string[] }>(
    "/v1/namespace.list_ontology",
    { ...scope(id), status: null },
    opts.signal,
  );
  return marked(r);
}

/** The terms of every status and kind whose name or alias the server folds as one of
 *  `names` (case, `-`, `_`, spaces, CamelCase and plurals). A server that ignores `names`
 *  would answer every term: that answer throws NotAppliedError instead. */
export async function listOntologyNames(id: Scope, names: string[], opts: RequestOpts = {}): Promise<OntologyEntry[]> {
  const r = await post<{ entries: OntologyEntry[]; degraded?: string[]; ignored_args?: string[] }>(
    "/v1/namespace.list_ontology",
    { ...scope(id), status: null, names },
    opts.signal,
  );
  return marked(requireApplied("namespace.list_ontology", r, ["names"]));
}

/** What a save changes of a term; a field left out keeps the stored value. */
export interface TermChanges extends Partial<RelationFields> {
  description?: string;
  cardinality?: string;
  status?: OntologyStatus;
  usage_notes?: string;
  /** The whole list: a kept ref in its `code_refs_declared` form, a new one as typed. */
  code_refs?: string[];
  transitive?: boolean;
  /** An entity type's entity kind spec; null clears it. Left out, the stored spec stays. */
  entity?: EntitySpec | null;
}

/** The term a save is of: the stored one, or the kind and name of a new one. */
export type TermKey = Pick<OntologyEntry, "kind" | "name" | "description" | "cardinality" | "status">;

/** How a not-applied line names each optional field a server can ignore. */
const FIELD_LABELS: Readonly<Record<string, string>> = {
  usage_notes: docsText("ui.structure.notes"),
  code_refs: docsText("ui.structure.refs"),
  transitive: docsText("ui.structure.transitive"),
  aliases: docsText("ui.structure.aliases"),
  inverse: docsText("ui.structure.relation_inverse"),
  direction: docsText("ui.structure.relation_direction"),
  authority_class: docsText("ui.structure.relation_authority"),
  from_types: docsText("ui.structure.relation_from_types"),
  to_types: docsText("ui.structure.relation_to_types"),
  attributes: docsText("ui.structure.relation_attributes"),
  entity: docsText("ui.structure.entity_kind"),
};

/** POST /v1/namespace.register_ontology. The register replaces a term's description,
 *  cardinality and status with what it is sent, and stores an omitted status as accepted,
 *  so all three are always sent: the stored ones unless `changes` changes them (an edit of a
 *  pending term's notes leaves it pending). The other fields are sent only when changed,
 *  and a field the server ignored throws NotAppliedError (the rest was stored). */
export async function registerOntologyTerm(
  id: Scope,
  term: TermKey,
  changes: TermChanges = {},
): Promise<{ registered: boolean; entry?: OntologyEntry | null; ignored_args?: string[] }> {
  const { description = term.description, cardinality = term.cardinality, status = term.status, ...fields } = changes;
  const sent = Object.keys(fields).filter((k) => fields[k as keyof typeof fields] !== undefined);
  const answer = await post<{ registered: boolean; entry?: OntologyEntry | null; ignored_args?: string[] }>(
    "/v1/namespace.register_ontology",
    { ...scope(id), kind: term.kind, name: term.name, description, cardinality, status, ...fields },
  );
  return requireApplied("namespace.register_ontology", answer, sent, { labels: FIELD_LABELS });
}

/** What a confirmation answers: whether anything was flagged, the change commits it covers
 *  (in full), how many refs it cleared and the term's refs as they now stand. */
export interface ConfirmAnswer {
  confirmed: boolean;
  commits: string[];
  cleared: number;
  refs: OntologyRef[];
}

/** A confirmation's 503 while a check of a repository the term refers to holds it. */
export const isRepositoryBusy = (e: unknown): e is ApiError =>
  e instanceof ApiError && e.status === 503 && e.detail.reason === "repository_busy";

/** How many seconds a busy answer asks to wait. */
export const busyWaitS = (e: ApiError) => Number(e.detail.retry_after_s) || e.retryAfter || 10;

/** What the one retry of a busy confirmation tells its caller: `onBusy` when the wait
 *  starts, `onRetry` when it is over and the confirmation is sent again. `signal` ends the
 *  wait: the confirmation is not sent again, and the call rejects with the signal's reason. */
export interface ConfirmWaits {
  onBusy?: (e: ApiError) => void;
  onRetry?: () => void;
  signal?: AbortSignal;
}

/** POST /v1/namespace.confirm_ontology: records that a possibly stale term still matches its
 *  code, at `seenCommits`, the change commits the person read. A check holds a repository for
 *  one short slice at a time, so a busy answer is sent once more after the wait it names; a
 *  second busy answer throws. `signal` stops only that wait: a request already sent may have
 *  been applied, so it is never aborted. */
export async function confirmOntology(
  id: Scope,
  term: Pick<OntologyEntry, "kind" | "name">,
  seenCommits: string[],
  note: string,
  { onBusy, onRetry, signal }: ConfirmWaits = {},
): Promise<ConfirmAnswer> {
  const send = () =>
    post<ConfirmAnswer>("/v1/namespace.confirm_ontology", {
      ...scope(id),
      kind: term.kind,
      name: term.name,
      seen_commits: seenCommits,
      note,
    });
  try {
    return await send();
  } catch (e) {
    if (!isRepositoryBusy(e)) throw e;
    onBusy?.(e);
    await wait(busyWaitS(e) * 1000, signal);
    onRetry?.();
    return send();
  }
}

// ===== Code ref suggestions =====

/** How many suggestions a code ref field offers at a step. */
const REF_SUGGESTIONS = 20;

/** The indexed paths of a code namespace under `prefix`. */
export async function refFiles(
  org: string,
  namespace: string,
  prefix: string,
  opts: RequestOpts = {},
): Promise<string[]> {
  const r = await post<{ files: { path: string }[] }>(
    "/v1/code.files",
    { org, namespace, path_prefix: prefix, limit: REF_SUGGESTIONS },
    opts.signal,
  );
  return r.files.map((f) => f.path);
}

/** The qualified names a file of a code namespace defines, each once, in source order:
 *  the outline lists each overload, and a ref names them all with one symbol. */
export async function refSymbols(
  org: string,
  namespace: string,
  path: string,
  opts: RequestOpts = {},
): Promise<string[]> {
  const r = await post<{ entries: { qualified_name: string }[] }>(
    "/v1/code.outline",
    { org, namespace, path },
    opts.signal,
  );
  return [...new Set(r.entries.map((e) => e.qualified_name))];
}

// ===== Categories =====

export interface Category {
  category_id: string;
  name: string;
  description: string;
  item_count: number;
}

export async function listCategories(id: Scope, opts: RequestOpts = {}): Promise<Category[]> {
  const r = await post<{ categories: Category[] }>("/v1/namespace.list_categories", scope(id), opts.signal);
  return r.categories;
}

/** `embedded: false` when the embedder failed: the category is stored, but category
 *  search cannot find it until it is registered again. `ifMatchSha256` is the guard:
 *  `absent` refuses a name that is registered, a hash refuses a description other than the
 *  one read, each with 409 `PRECONDITION_FAILED`. `written: false` when the category
 *  already held this description. A server that predates the guard names it in
 *  `ignored_args` and replaces the category. */
export async function registerCategory(
  id: Scope,
  name: string,
  description: string,
  ifMatchSha256?: string,
): Promise<{ category_id: string; embedded: boolean; written?: boolean; ignored_args?: string[] }> {
  return post("/v1/namespace.register_category", {
    ...scope(id),
    name,
    description,
    ...(ifMatchSha256 ? { if_match_sha256: ifMatchSha256 } : {}),
  });
}
