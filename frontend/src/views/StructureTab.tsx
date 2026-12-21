import {
  memo,
  type MutableRefObject,
  useCallback,
  useDeferredValue,
  useEffect,
  useId,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { Select } from "@clickhouse/click-ui/Select";
import { Table } from "@clickhouse/click-ui/Table";
import { TextAreaField } from "@clickhouse/click-ui/TextAreaField";
import { TextField } from "@clickhouse/click-ui/TextField";
import {
  RECORD_LIMIT,
  clearProfileSchema,
  decideRecordSchema,
  getProfileSchema,
  listCategories,
  listOntology,
  listRecordSchemas,
  queryRecords,
  recordConflicts,
  recordHistory,
  registerCategory,
  registerOntologyTerm,
  registerRecordSchema,
  setProfileSchema,
  STALE_STATES,
  type Category,
  type ConfirmAnswer,
  type OntologyEntry,
  type OntologyStatus,
  type ProfileSchema,
  type RecordConflict,
  type RecordSchema,
  type SchemaField,
  type SchemaFieldType,
  type TypedRecord,
} from "../api/structure";
import { setViewParam, urlParam, useIdentity, useStore } from "../lib/state";
import { useUrlParam } from "../lib/useUrlParam";
import { useAbortableEffect } from "../lib/hooks";
import { ApiError } from "../lib/errors";
import { humanizeError } from "../lib/errorWords";
import { callReason, roleReason } from "../lib/callReason";
import { openAssistantSoon, useDock } from "../lib/assistantDock";
import { useNamespaceRoleRead } from "../lib/namespaceRole";
import { confirmAction } from "../components/ConfirmDialog";
import { toast, toastError } from "../components/Toast";
import { PastTimeControl, timeChosen, usePastTime } from "../components/PastTimeControl";
import { NO_STATED_DATE, NOT_ANSWERED, RECORDED, SINCE } from "../lib/pastTimeWords";
import { ListState } from "../components/ui/ListState";
import { Modal, ModalFooter } from "../components/ui/Modal";
import {
  Alert,
  ChoiceGroup,
  type ChoiceOption,
  ListRow,
  ListTime,
  Loading,
  Panel,
  SectionHeading,
  Unavailable,
} from "../components/ui";
import { BusyButton } from "../components/ui/BusyButton";
import { RowMenu, type RowMenuItem } from "../components/ui/RowMenu";
import { EntityIdentityPanel } from "./EntityIdentityPanel";
import { EntityKindEditor, entitySummary } from "./EntityKindEditor";
import { TermDialog, kindLabel, statusWord, termKey } from "../flows/TermDialog";
import { docsCount, docsText, shortCommit, type DocsTextKey } from "../lib/docsText";
import { fmtInt } from "../lib/format";
import { openButtonRows, useRowNav } from "../lib/useRowNav";
import { MORE_SHOWN, useShowMore } from "../lib/useShowMore";
import { CodeRefChip, namesakeRepos, refParts } from "./structure/CodeRefChip";
import { StaleTermPanel, confirmedLine, lastConfirmation } from "./structure/StaleTermPanel";

/**
 * Settings → Structure: what a namespace declares about the shape of its memory. The
 * typed-record schemas (and the records written against them), the schema profiles are
 * built to, the graph's entity types and relations, which stored entity names are one
 * entity (the Entity identity panel), and the category registry. Anyone
 * who reads the namespace sees them; each change is offered to the role its op asks, and
 * shown unavailable, with the role it needs, to anyone else.
 * Setup keys it by namespace, so a switch starts it afresh.
 */
export function StructureTab() {
  const identity = useIdentity();
  const whoami = useStore((s) => s.whoami);
  const roleRead = useNamespaceRoleRead(identity.namespace);
  const why = (op: Parameters<typeof callReason>[0]) => callReason(op, roleRead, whoami, identity.namespace);
  return (
    <div className="max-w-4xl space-y-6">
      <RecordSchemas registerReason={why("memory_schema.register")} decideReason={why("memory_schema.approve")} />
      <ProfileSchemaPanel setReason={why("profile_schema.set")} clearReason={why("profile_schema.clear")} />
      <Vocabulary
        registerReason={why("namespace.register_ontology")}
        confirmReason={why("namespace.confirm_ontology")}
      />
      <EntityIdentityPanel readReason={why("entity.history")} decideReason={why("entity.decide")} />
      <Categories addReason={why("namespace.register_category")} />
    </div>
  );
}

/** One section's read: the rows, a failure with Retry, and a reload after a change.
 *  `asked` names what the read is of: when it changes the rows shown are dropped and read
 *  again. */
function useSection<T>(read: (signal: AbortSignal) => Promise<T>, asked = "") {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [reload, setReload] = useState(0);
  useAbortableEffect(
    (signal, live) => {
      setError(null);
      if (asked) setData(null);
      read(signal)
        .then((d) => live() && setData(d))
        .catch((e) => live() && setError(e));
    },
    [reload, asked],
  );
  return { data, setData, error, refresh: () => setReload((n) => n + 1) };
}

/** What a section shows before its rows: the failure with Retry, or that it is loading. */
function SectionState({
  error,
  loading,
  things,
  onRetry,
}: {
  error: unknown;
  loading: boolean;
  things: string;
  onRetry: () => void;
}) {
  if (error) return <ListState kind="error" things={things} error={error} onRetry={onRetry} />;
  return loading ? <Loading label={`Loading ${things}`} /> : null;
}

// ─── Record schemas ────────────────────────────────────────────────────

const SCHEMA_BADGE: Record<string, "warning" | "neutral"> = { proposed: "warning", rejected: "neutral" };

/** Each `…Reason` is why the caller cannot make that change (the role it needs), or null. */
type Reason = string | null;

function RecordSchemas({ registerReason, decideReason }: { registerReason: Reason; decideReason: Reason }) {
  const identity = useIdentity();
  const { data, error, refresh } = useSection((signal) => listRecordSchemas(identity, { signal }));
  const [adding, setAdding] = useState(false);
  const [records, setRecords] = useState<RecordSchema | null>(null);
  const [deciding, setDeciding] = useState<string | null>(null);

  const decide = async (name: string, decision: "approve" | "reject") => {
    setDeciding(name);
    try {
      await decideRecordSchema(identity, name, decision);
      toast(decision === "approve" ? `Approved ${name}` : `Rejected ${name}`, "ok");
      refresh();
    } catch (e) {
      toastError("Failed", e);
    } finally {
      setDeciding(null);
    }
  };

  return (
    <Panel>
      <SectionHeading
        label="Record schemas"
        level={2}
        caption="Named fields typed records are written against."
        actions={
          <Unavailable reason={registerReason}>
            <Button type="secondary" htmlType="button" iconLeft="plus" onClick={() => setAdding(true)}>
              New schema
            </Button>
          </Unavailable>
        }
      />
      <SectionState error={error} loading={data === null} things="record schemas" onRetry={refresh} />
      {data?.schemas.length === 0 && (
        <p className="mt-2 text-sm text-text-muted">
          {registerReason ? "No record schema yet." : "No record schema yet. Add one with New schema."}
        </p>
      )}
      <ul className="mt-2 divide-y divide-border">
        {data?.schemas.map((s) => (
          <li key={s.name} className="flex flex-wrap items-center gap-2 py-2">
            <div className="min-w-0 flex-1">
              <div className="flex items-center gap-2">
                <span className="font-mono text-sm">{s.name}</span>
                {s.status !== "active" && (
                  <Badge text={s.status} state={SCHEMA_BADGE[s.status] ?? "neutral"} size="sm" />
                )}
              </div>
              <div className="text-xs text-text-muted">{s.fields.map((f) => `${f.name}: ${f.type}`).join(", ")}</div>
            </div>
            {s.status === "proposed" && (
              <>
                <Unavailable reason={decideReason}>
                  <Button
                    type="secondary"
                    htmlType="button"
                    disabled={deciding !== null}
                    onClick={() => void decide(s.name, "reject")}
                  >
                    Reject
                  </Button>
                </Unavailable>
                <Unavailable reason={decideReason}>
                  <Button
                    type="secondary"
                    htmlType="button"
                    disabled={deciding !== null}
                    onClick={() => void decide(s.name, "approve")}
                  >
                    Approve
                  </Button>
                </Unavailable>
              </>
            )}
            {s.status === "active" && (
              <Button type="empty" htmlType="button" onClick={() => setRecords(s)}>
                Records
              </Button>
            )}
          </li>
        ))}
      </ul>
      {adding && (
        <NewSchemaDialog
          existing={data?.schemas ?? []}
          onClose={(added) => {
            setAdding(false);
            if (added) refresh();
          }}
        />
      )}
      {records && <RecordsDialog schema={records} onClose={() => setRecords(null)} />}
    </Panel>
  );
}

const FIELD_TYPES: SchemaFieldType[] = ["string", "number", "integer", "boolean"];
const blankField = (): SchemaField => ({ name: "", type: "string", required: false, identity: false });

function NewSchemaDialog({ existing, onClose }: { existing: RecordSchema[]; onClose: (added: boolean) => void }) {
  const identity = useIdentity();
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [fields, setFields] = useState<SchemaField[]>([blankField()]);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const named = fields.filter((f) => f.name.trim());
  const ready = name.trim() !== "" && named.length > 0 && !busy;
  // Schemas are keyed by name: registering one that exists replaces its fields.
  const replaces = existing.some((s) => s.name === name.trim());
  const edit = (i: number, change: Partial<SchemaField>) =>
    setFields((fs) => fs.map((f, j) => (j === i ? { ...f, ...change } : f)));

  const submit = async () => {
    if (!ready) return;
    setBusy(true);
    setError(null);
    try {
      await registerRecordSchema(
        identity,
        name.trim(),
        description.trim(),
        named.map((f) => ({ ...f, name: f.name.trim() })),
      );
      toast(`${replaces ? "Replaced" : "Registered"} ${name.trim()}`, "ok");
      onClose(true);
    } catch (e) {
      setError(humanizeError(e));
      setBusy(false);
    }
  };

  return (
    <Modal open onOpenChange={(v) => !v && onClose(false)} title="New record schema" className="w-full max-w-[640px]">
      <form
        onSubmit={(e) => {
          e.preventDefault();
          void submit();
        }}
      >
        <div className="space-y-4">
          <TextField id="schema-name" label="Name" value={name} onChange={setName} />
          {replaces && <Alert state="warning" text={`${name.trim()} exists: registering replaces its fields.`} />}
          <TextField id="schema-description" label="Description" value={description} onChange={setDescription} />
          <fieldset className="space-y-2">
            <legend className="text-sm text-text mb-1">Fields</legend>
            {fields.map((f, i) => (
              <div key={i} className="flex flex-wrap items-end gap-2">
                <TextField
                  id={`schema-field-${i}`}
                  label={`Field ${i + 1}`}
                  value={f.name}
                  onChange={(v) => edit(i, { name: v })}
                />
                <div className="w-32">
                  <Select
                    value={f.type}
                    onSelect={(v) => edit(i, { type: v as SchemaFieldType })}
                    triggerProps={{ "aria-label": `Type of field ${i + 1}` }}
                  >
                    {FIELD_TYPES.map((t) => (
                      <Select.Item key={t} value={t}>
                        {t}
                      </Select.Item>
                    ))}
                  </Select>
                </div>
                <Checkbox
                  label="Required"
                  checked={f.required}
                  onCheckedChange={(c) => edit(i, { required: c === true })}
                />
                <Checkbox
                  label="Identity"
                  checked={f.identity}
                  onCheckedChange={(c) => edit(i, { identity: c === true })}
                />
                {fields.length > 1 && (
                  <Button
                    type="empty"
                    htmlType="button"
                    iconLeft="trash"
                    aria-label={`Remove field ${i + 1}`}
                    onClick={() => setFields((fs) => fs.filter((_, j) => j !== i))}
                  />
                )}
              </div>
            ))}
            <Button
              type="empty"
              htmlType="button"
              iconLeft="plus"
              onClick={() => setFields((fs) => [...fs, blankField()])}
            >
              Add a field
            </Button>
          </fieldset>
          {error && <Alert role="alert" state="danger" text={error} />}
        </div>
        <ModalFooter>
          <Button type="secondary" htmlType="button" onClick={() => onClose(false)}>
            Cancel
          </Button>
          <Button type="primary" htmlType="submit" disabled={!ready} loading={busy}>
            Register
          </Button>
        </ModalFooter>
      </form>
    </Modal>
  );
}

function formatCell(v: unknown): string {
  return v === null || v === undefined ? "—" : typeof v === "object" ? JSON.stringify(v) : String(v);
}

// Under 769 px Click UI's Table lays each row out as a card of wrapping cells: with a time
// chosen the key and the recorded time take a whole line each.
const CARD_WIDE = "[@media(max-width:768px)]:min-w-0 [@media(max-width:768px)]:basis-full";

/** The records of one schema as they stand, or with a time chosen as they were then,
 *  each with when its version was recorded, a mark where it states no date and what
 *  happened to it since; and the fields where a newer record disagreed with the one it
 *  superseded, where a disagreement opens the superseded record's versions. The two times
 *  are kept in the address. An answer for a time that carries no coverage is not shown:
 *  it is today's. */
function RecordsDialog({ schema, onClose }: { schema: RecordSchema; onClose: () => void }) {
  const identity = useIdentity();
  const [time, setTime] = usePastTime();
  const then = timeChosen(time);
  const records = useSection(
    async (signal) => {
      const answer = await queryRecords(identity, schema.name, {
        signal,
        known_as_of: time.knownAsOf,
        as_of: time.asOf,
      });
      if (then && !answer.coverage) throw new Error(NOT_ANSWERED);
      return answer;
    },
    `${time.knownAsOf ?? ""}|${time.asOf ?? ""}`,
  );
  const conflicts = useSection((signal) => recordConflicts(identity, schema.name, { signal }));
  const [prior, setPrior] = useState<{ key: string; rows: TypedRecord[] } | null>(null);
  const [opening, setOpening] = useState(false);
  // One prior record is read at a time (the buttons hold meanwhile); closing aborts it.
  const priorRead = useRef<AbortController | null>(null);
  useEffect(() => () => priorRead.current?.abort(), []);
  const openPrior = async (c: RecordConflict) => {
    const ctrl = new AbortController();
    priorRead.current = ctrl;
    setOpening(true);
    try {
      const r = await recordHistory(identity, c.prior_record_id, { signal: ctrl.signal });
      if (!ctrl.signal.aborted) setPrior({ key: c.memory_key, rows: r.rows });
    } catch (e) {
      if (!ctrl.signal.aborted) toastError("Couldn't read the prior record", e, { read: true });
    } finally {
      if (!ctrl.signal.aborted) setOpening(false);
    }
  };
  const rows = records.data;
  // The schema's fields in order, then any key an older field set left in a record.
  const columns = [
    ...new Set([...schema.fields.map((f) => f.name), ...(rows?.rows ?? []).flatMap((r) => Object.keys(r.record))]),
  ];
  return (
    <Modal
      open
      onOpenChange={(v) => !v && onClose()}
      title={`Records of ${schema.name}`}
      className="w-full max-w-[880px]"
    >
      <div className="mb-3">
        <PastTimeControl time={time} onChange={setTime} coverage={then ? rows?.coverage : null} />
      </div>
      <SectionState error={records.error} loading={rows === null} things="records" onRetry={records.refresh} />
      {rows?.rows.length === 0 && (
        <p className="text-sm text-text-muted">{then ? "No record then." : "No record yet."}</p>
      )}
      {!!rows?.rows.length && (
        <>
          <Table
            aria-label={`Records of ${schema.name}`}
            size="sm"
            headers={[
              { label: "Key" },
              ...(then ? [{ label: RECORDED }, { label: "Since then" }] : []),
              ...columns.map((c) => ({ label: c })),
            ]}
            rows={rows.rows.map((r) => {
              const since = r.since ? SINCE[r.since] : undefined;
              return {
                id: r.record_id,
                items: [
                  {
                    className: then ? CARD_WIDE : undefined,
                    label: <span className="font-mono text-xs">{r.memory_key}</span>,
                  },
                  ...(then
                    ? [
                        {
                          className: CARD_WIDE,
                          label: r.recorded_at ? (
                            <span className="inline-flex flex-wrap items-baseline gap-x-1.5 text-xs">
                              <ListTime time={r.recorded_at} quiet />
                              {r.valid_basis === "first_write" && (
                                <span className="text-xs text-text-muted">{NO_STATED_DATE}</span>
                              )}
                            </span>
                          ) : (
                            ""
                          ),
                        },
                        { label: since ? <Badge size="sm" state={since.state} text={since.text} /> : "" },
                      ]
                    : []),
                  ...columns.map((c) => ({ label: <span className="text-xs">{formatCell(r.record[c])}</span> })),
                ],
              };
            })}
          />
          {rows.truncated && (
            <p className="mt-1 text-xs text-text-muted">
              The {RECORD_LIMIT} most recently {then ? "recorded" : "updated"} records.
            </p>
          )}
        </>
      )}
      <div className="mt-4">
        <SectionState
          error={conflicts.error}
          loading={conflicts.data === null}
          things="disagreements"
          onRetry={conflicts.refresh}
        />
      </div>
      {!!conflicts.data?.rows.length && (
        <section className="mt-4">
          <SectionHeading label="Disagreements" level={3} count={conflicts.data.rows.length} />
          <ul className="mt-1 space-y-1 text-xs">
            {conflicts.data.rows.map((c) => (
              <li key={`${c.incoming_record_id}-${c.field_name}`} className="flex flex-wrap items-center gap-2">
                <span className="font-mono">{c.memory_key}</span>
                <span>
                  {c.field_name}: {formatCell(c.prior_value)} → {formatCell(c.incoming_value)}
                </span>
                {c.detected_at && <ListTime time={c.detected_at} quiet />}
                <Button
                  type="empty"
                  htmlType="button"
                  disabled={opening}
                  aria-label={`Prior record of ${c.memory_key}`}
                  onClick={() => void openPrior(c)}
                >
                  Prior record
                </Button>
              </li>
            ))}
          </ul>
          {conflicts.data.truncated && (
            <p className="mt-1 text-xs text-text-muted">The {RECORD_LIMIT} newest disagreements.</p>
          )}
        </section>
      )}
      {prior && (
        <section className="mt-4">
          <SectionHeading label={`The prior record of ${prior.key}`} level={3} count={prior.rows.length} />
          <ul className="mt-1 space-y-1 text-xs">
            {prior.rows.map((r, i) => (
              <li key={i} className="font-mono">
                {r.status} · {JSON.stringify(r.record)}
              </li>
            ))}
          </ul>
        </section>
      )}
      <ModalFooter>
        <Button type="secondary" htmlType="button" onClick={onClose}>
          Close
        </Button>
      </ModalFooter>
    </Modal>
  );
}

// ─── Profile schema ────────────────────────────────────────────────────

// A schema the server takes: 1-64 properties, each with a type and a description.
const PROFILE_EXAMPLE = JSON.stringify(
  { type: "object", properties: { timezone: { type: "string", description: "The user's IANA time zone" } } },
  null,
  2,
);

function ProfileSchemaPanel({ setReason, clearReason }: { setReason: Reason; clearReason: Reason }) {
  const identity = useIdentity();
  const { data, setData, error, refresh } = useSection<ProfileSchema>((signal) =>
    getProfileSchema(identity, { signal }),
  );
  const [draft, setDraft] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const shown = draft ?? (data?.found ? JSON.stringify(data.json_schema, null, 2) : "");
  let parseError: string | null = null;
  if (draft !== null && draft.trim()) {
    try {
      const parsed: unknown = JSON.parse(draft);
      if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) parseError = "Must be a JSON object";
    } catch {
      parseError = "Not valid JSON";
    }
  }

  const save = async (clear: boolean) => {
    if (clear && !(await confirmAction({ title: "Remove the profile schema?", danger: true }))) return;
    const replacing = !clear && data?.found;
    if (
      replacing &&
      !(await confirmAction({
        title: "Replace the profile schema?",
        message: "A change to its properties leaves every user's profile out of date until it is rebuilt.",
        confirmLabel: "Replace",
      }))
    )
      return;
    setBusy(true);
    try {
      if (clear) {
        // Clear answers the schema it removed, so the panel goes empty itself.
        await clearProfileSchema(identity);
        setData({ found: false, json_schema: {}, updated_by: "", updated_at: null });
      } else {
        // Set answers the schema as it now stands: shown at once.
        setData(await setProfileSchema(identity, JSON.parse(shown)));
      }
      toast(clear ? "Profile schema removed" : "Profile schema saved", "ok");
      setDraft(null);
    } catch (e) {
      toastError("Failed", e);
    } finally {
      setBusy(false);
    }
  };

  return (
    <Panel>
      <SectionHeading label="Profile schema" level={2} caption="The JSON Schema a user's structured profile follows." />
      <SectionState error={error} loading={data === null} things="the profile schema" onRetry={refresh} />
      {data && (
        <div className="mt-2 space-y-2">
          <TextAreaField
            id="profile-schema"
            label="JSON Schema"
            value={shown}
            onChange={setDraft}
            rows={8}
            disabled={!!setReason}
            placeholder={setReason ? "No profile schema." : PROFILE_EXAMPLE}
            error={parseError ?? undefined}
          />
          {data.updated_by && (
            <p className="text-xs text-text-muted">
              Set by {data.updated_by} {data.updated_at && <ListTime time={data.updated_at} quiet />}
            </p>
          )}
          <div className="flex justify-end gap-2">
            {data.found && (
              <Unavailable reason={clearReason}>
                <Button type="secondary" htmlType="button" disabled={busy} onClick={() => void save(true)}>
                  Remove
                </Button>
              </Unavailable>
            )}
            {/* Unavailable, it stays focusable so its reason is read: never natively disabled. */}
            <Unavailable reason={setReason}>
              <Button
                type="primary"
                htmlType="button"
                disabled={!setReason && (busy || draft === null || !shown.trim() || !!parseError)}
                onClick={() => void save(false)}
              >
                Save schema
              </Button>
            </Unavailable>
          </div>
        </div>
      )}
    </Panel>
  );
}

// ─── Team vocabulary ───────────────────────────────────────────────────

type Filter = "live" | "stale" | "retired";
/** The filters, Possibly stale with its count. */
const filters = (stale: number): ChoiceOption<Filter>[] => [
  { value: "live", label: docsText("ui.structure.filter.live") },
  { value: "stale", label: docsText("ui.trust.possibly_stale", { n: fmtInt(stale) }) },
  { value: "retired", label: docsText("ui.structure.filter.retired") },
];
/** The filter the address names (`?filter=stale`, `?filter=retired`), else the default. */
const filterOf = (value: string | null): Filter => (value === "stale" || value === "retired" ? value : "live");
/** An accepted term a ref of which was renamed, changed or removed since it was confirmed. */
const isStale = (e: OntologyEntry) => e.status === "accepted" && e.possibly_stale === true;

/** The term confirmed last: its row keeps the sentence, and the commits it covers, until the
 *  person's next action in the page reads the list again. */
interface Settled {
  key: string;
  sentence: string;
  commits: string[];
}

/** Find's comparison: case, `-`, `_` and spaces folded. */
const findable = (text: string) => text.toLowerCase().replace(/[-_\s]+/g, "");
/** Whether Find's folded `query` is in a term's name or one of its aliases. */
const found = (e: OntologyEntry, query: string) =>
  [e.name, ...(e.aliases ?? [])].some((n) => findable(n).includes(query));

/** The rows `filter` lists, the pending terms before the accepted ones by default, narrowed
 *  by Find's folded `query`. `kept`, the term confirmed last, stays under Possibly stale until
 *  the list is read again. */
function termsUnder(entries: OntologyEntry[], filter: Filter, query: string, kept?: string): OntologyEntry[] {
  const all =
    filter === "retired"
      ? entries.filter((e) => e.status === "tombstoned")
      : filter === "stale"
        ? entries.filter((e) => isStale(e) || termKey(e) === kept)
        : [...entries.filter((e) => e.status === "pending"), ...entries.filter((e) => e.status === "accepted")];
  return query ? all.filter((e) => found(e, query)) : all;
}

/** Why a worklist link's term has no row under `filter`. */
function notListed(term: string, filter: Filter): string {
  const name = term.slice(term.indexOf("/") + 1);
  return filter === "stale"
    ? docsText("ui.structure.no_longer_stale", { name })
    : docsText("ui.structure.not_listed", { name, filter: docsText(`ui.structure.filter.${filter}`) });
}

/**
 * A worklist link (`?term=<kind>/<name>`, with its `filter`): `arrive` is called with the
 * link's filter, its term and whether that filter lists the term, on a list read after the
 * link. A tab already open read its list before the link, maybe before the term was flagged,
 * so the link has it read again. Once the row `arrive` revealed is drawn, its open button
 * takes the focus, which makes it the list's current row; then, as for a term not listed,
 * the address drops the term, so a reload keeps the filter and moves the focus nowhere.
 * Answers the term until it is dropped.
 */
function useTermLink(
  data: OntologyEntry[] | null,
  refresh: () => void,
  list: MutableRefObject<HTMLUListElement | null>,
  arrive: (filter: Filter, term: string, listed: boolean) => void,
): string | null {
  const term = useUrlParam("term");
  // The list the link arrived over, which it does not decide on.
  const over = useRef<OntologyEntry[] | null>(null);
  // The listed term whose row takes the focus once drawn.
  const landing = useRef<string | null>(null);
  useEffect(() => {
    if (!term) return;
    over.current = data;
    if (data !== null) refresh();
  }, [term]);
  useEffect(() => {
    if (!term || data === null || data === over.current) return;
    const filter = filterOf(urlParam("filter"));
    const listed = termsUnder(data, filter, "").some((e) => termKey(e) === term);
    arrive(filter, term, listed);
    if (listed) landing.current = term;
    else setViewParam("term", null);
  }, [term, data]);
  // After each render until the row is drawn: a reveal past Show more draws it a render late.
  useLayoutEffect(() => {
    const key = landing.current;
    const open = key ? list.current?.querySelector<HTMLElement>(`[data-key="${CSS.escape(key)}"]`) : null;
    if (!open) return;
    landing.current = null;
    open.closest(".list-row")?.scrollIntoView?.({ block: "nearest" });
    open.focus({ preventScroll: true });
    setViewParam("term", null);
  });
  return term;
}

// One empty list for every render before the first answer: the memos key on it.
const NO_TERMS: OntologyEntry[] = [];

/** How the rows are told apart, and each one's open button found. */
const TERM_ROWS = { key: termKey, rows: openButtonRows };

/** A status write a row makes, and how its toast words the answer. */
type RowAction = "accept" | "reject" | "retire" | "restore" | "restore_pending";
const ACTION_STATUS: Record<RowAction, OntologyStatus> = {
  accept: "accepted",
  reject: "tombstoned",
  retire: "tombstoned",
  restore: "accepted",
  restore_pending: "pending",
};

/** Draft from code: the Assistant opens on a tune card of entity types drafted from the
 *  domain types in the namespace's indexed repositories alone, read with no model call, its
 *  controls offering the memories' drafts too. The server drafts from code for any reader,
 *  but accepting or rejecting a draft takes an admin, so the button is an admin's, as the
 *  card's own toggle is. The card's code loads with the panel's, not with this page. */
function DraftFromCode() {
  const namespace = useIdentity().namespace;
  const whoami = useStore((s) => s.whoami);
  const roleRead = useNamespaceRoleRead(namespace);
  // While an answer comes in, no card joins the conversation.
  const answering = useDock((s) => s.working);
  const reason =
    roleReason("admin", roleRead, whoami, namespace) ??
    (answering ? docsText("ui.structure.draft_from_code_answering") : null);
  const start = () =>
    void import("./assistant/cards/cardStore")
      .then((m) => {
        m.startCodeDrafts(namespace, roleRead, whoami);
        openAssistantSoon();
      })
      .catch((e: unknown) => toastError("Couldn't open the Assistant", e));
  return (
    <Unavailable reason={reason} tip={docsText("ui.structure.draft_from_code_tip")}>
      <Button type="secondary" htmlType="button" onClick={start}>
        {docsText("ui.structure.draft_from_code")}
      </Button>
    </Unavailable>
  );
}

/**
 * The team vocabulary: every term of every kind, the accepted and pending ones by default,
 * the possibly stale and the retired and rejected ones under their own filters, which the
 * address keeps. Find narrows the rows by name and alias. The rows are one tab stop, drawn a
 * step at a time; a row's name opens TermDialog, and its button and menu change its status
 * at once, a retire or a reject with an Undo. A possibly stale row shows what changed behind
 * a disclosure, open under its filter, where Still accurate confirms it; the confirmation is
 * said in the list's status line and in the row, and the list is read again only at the
 * person's next action. A worklist link (`?term=<kind>/<name>`) opens at its row in a list
 * read after the link, with the focus on it, and the address then drops the term
 * (`useTermLink`). When a row leaves the list under the focus, the focus goes to the row
 * after it, else the one before, else the heading (the filter, under Possibly stale).
 */
function Vocabulary({ registerReason, confirmReason }: { registerReason: Reason; confirmReason: Reason }) {
  const identity = useIdentity();
  const { data, setData, error, refresh } = useSection<OntologyEntry[]>((signal) => listOntology(identity, { signal }));
  const [filter, setFilter] = useState<Filter>(() => filterOf(urlParam("filter")));
  const [find, setFind] = useState("");
  const query = findable(useDeferredValue(find).trim());
  // The term the dialog edits: null for a new one, undefined while it is closed.
  const [editing, setEditing] = useState<OntologyEntry | null | undefined>(undefined);
  // The entity type whose entity kind the editor is open on.
  const [kindOf, setKindOf] = useState<OntologyEntry | null>(null);
  // A row drawn past Show more: the term "Open {other}" opened.
  const [reveal, setReveal] = useState<string | null>(null);
  // The rows whose status write runs: a row takes one write at a time, the others stay free.
  const [busyKeys, setBusyKeys] = useState<ReadonlySet<string>>(() => new Set());
  const busy = useRef(new Set<string>());
  // "What changed" opened or closed by hand, by term: open under Possibly stale otherwise.
  const [disclosed, setDisclosed] = useState<Readonly<Record<string, boolean>>>({});
  // The status line's sentence (a confirmation, a link to a term its filter does not list),
  // kept until the next status replaces it: a re-read of the list does not.
  const [notice, setNotice] = useState("");
  const [settled, setSettled] = useState<Settled | null>(null);
  const headingId = useId();
  const filterBox = useRef<HTMLDivElement>(null);
  const entries = data ?? NO_TERMS;
  const namesakes = useMemo(() => namesakeRepos(entries), [entries]);
  const staleCount = useMemo(() => entries.filter(isStale).length, [entries]);
  const rows = useMemo(() => termsUnder(entries, filter, query, settled?.key), [entries, filter, query, settled]);
  const heading = () => document.getElementById(headingId);
  const revealed = rows.find((e) => termKey(e) === reveal) ?? null;
  const { shown, list, moreLabel, showMore } = useShowMore<OntologyEntry>(
    rows,
    MORE_SHOWN,
    TERM_ROWS,
    revealed,
    heading,
  );
  const nav = useRowNav({ enabled: editing === undefined && shown.length > 0 });
  // The list as last read. An Undo writes the status back over the term as it stands then:
  // the register replaces the description and cardinality with what it is sent, and a toast
  // with an action stays until it is used, so the term may have been edited meanwhile.
  const latest = useRef(entries);
  useEffect(() => {
    latest.current = entries;
  }, [entries]);

  // After a confirmation the list is read again at the person's next action in the page (a
  // filter, Find, a row's button, Show more), never by a timer, so neither the sentence nor
  // the focus is taken before it is read.
  const settle = () => {
    if (!settled) return;
    setSettled(null);
    refresh();
  };
  // The status line keeps its sentence through Find and a filter change, unless they empty
  // the list: the list's own sentence then takes its place.
  const changeFilter = (next: Filter) => {
    settle();
    if (termsUnder(entries, next, query).length === 0) setNotice("");
    setFilter(next);
    setViewParam("filter", next === "live" ? null : next);
  };
  const changeFind = (text: string) => {
    settle();
    if (termsUnder(entries, filter, findable(text.trim())).length === 0) setNotice("");
    setFind(text);
  };

  // The row the focus was last in, and its place: when a re-read takes it out from under
  // the focus, the focus goes to the row that took its place, else the one before, else the
  // heading. A focus already elsewhere (a toast's Undo, a dialog) stays there.
  const lastRow = useRef<{ key: string; index: number } | null>(null);
  useEffect(() => {
    const el = list.current;
    const note = (ev: FocusEvent) => {
      const at = ev.target instanceof Element ? ev.target.closest(".list-row") : null;
      const open = TERM_ROWS.rows(el);
      const index = open.findIndex(([, button]) => at?.contains(button));
      if (index >= 0) lastRow.current = { key: open[index][0], index };
    };
    el?.addEventListener("focusin", note);
    return () => el?.removeEventListener("focusin", note);
  }, [list]);
  useLayoutEffect(() => {
    const was = lastRow.current;
    if (!was || shown.some((e) => termKey(e) === was.key)) return;
    lastRow.current = null;
    if (document.activeElement && document.activeElement !== document.body) return;
    const open = TERM_ROWS.rows(list.current);
    const filterChoice =
      filter === "stale" ? filterBox.current?.querySelector<HTMLElement>('[role="radio"][aria-checked="true"]') : null;
    (open[was.index]?.[1] ?? open[was.index - 1]?.[1] ?? filterChoice ?? heading())?.focus();
  }, [shown]);

  // A worklist link: its filter, and its row drawn past Show more with "What changed" open;
  // a term its filter does not list is said so.
  const linked = useTermLink(data, refresh, list, (next, term, listed) => {
    setFilter(next);
    setFind("");
    if (listed) {
      setReveal(term);
      setDisclosed((d) => ({ ...d, [term]: true }));
    } else setNotice(notListed(term, next));
  });

  // The settled row's sentence takes the focus from the panel it replaces.
  useLayoutEffect(() => {
    if (settled) list.current?.querySelector<HTMLElement>("[data-settled]")?.focus();
  }, [settled]);
  // A confirmation, or an answer that nothing was flagged any more, settles the row.
  const confirmed = (e: OntologyEntry, answer: ConfirmAnswer) => {
    const key = termKey(e);
    const words = { name: e.name, n: fmtInt(answer.cleared) };
    const sentence = answer.confirmed
      ? docsText(answer.cleared === 1 ? "ui.structure.confirmed_one" : "ui.structure.confirmed", words)
      : docsText("ui.structure.nothing_to_confirm", words);
    // The count and the row's badge follow the answer's refs at once; the row stays until the
    // re-read.
    setData(
      (all) =>
        all?.map((x) =>
          termKey(x) === key
            ? { ...x, refs: answer.refs, possibly_stale: answer.refs.some((r) => STALE_STATES.has(r.state)) }
            : x,
        ) ?? all,
    );
    setNotice(sentence);
    setSettled({ key, sentence, commits: answer.commits.map(shortCommit) });
  };
  const toggle = (key: string) => {
    settle();
    setDisclosed((d) => ({ ...d, [key]: !(d[key] ?? filter === "stale") }));
  };
  const edit = (e: OntologyEntry) => {
    settle();
    setEditing(e);
  };
  const editKind = (e: OntologyEntry) => {
    settle();
    setKindOf(e);
  };

  const act = useCallback(
    async (e: OntologyEntry, action: RowAction) => {
      const key = termKey(e);
      if (busy.current.has(key)) return;
      settle();
      busy.current.add(key);
      setBusyKeys(new Set(busy.current));
      const name = e.name;
      try {
        const answer = await registerOntologyTerm(identity, e, { status: ACTION_STATUS[action] });
        if (action === "accept") toast(docsText("ui.structure.accepted", { name }), "ok");
        else if (action === "restore") toast(docsText("ui.structure.restored", { name }), "ok");
        else if (action === "restore_pending") toast(docsText("ui.structure.restored_pending", { name }), "ok");
        else {
          // The answer says which it was: a term never accepted is rejected, any other retired.
          const said = answer.entry?.rejected ? "ui.structure.rejected" : "ui.structure.retired";
          const undo = () =>
            void registerOntologyTerm(identity, latest.current.find((x) => termKey(x) === key) ?? e, {
              status: e.status,
            })
              .then(() => {
                toast(
                  docsText(e.status === "pending" ? "ui.structure.restored_pending" : "ui.structure.restored", {
                    name,
                  }),
                  "ok",
                );
                refresh();
              })
              .catch((err: unknown) => toastError(docsText("ui.structure.change_failed", { name }), err));
          toast(docsText(said, { name }), "ok", { action: { label: docsText("ui.structure.undo"), run: undo } });
        }
        refresh();
      } catch (err) {
        toastError(docsText("ui.structure.change_failed", { name }), err);
      } finally {
        busy.current.delete(key);
        setBusyKeys(new Set(busy.current));
      }
    },
    [identity, refresh, settle],
  );

  // "Open {other}" in the dialog's name check: an accepted or pending term opens in the
  // dialog, a retired or rejected one is shown with the focus on Restore. Either row is
  // drawn, so it can take the focus: under the filter that lists it, with a Find that would
  // hide it cleared, and even past Show more.
  const opened = useRef<OntologyEntry | null>(null);
  const openOther = (other: OntologyEntry) => {
    opened.current = other;
    changeFilter(other.status === "tombstoned" ? "retired" : "live");
    if (!found(other, findable(find.trim()))) setFind("");
    setReveal(termKey(other));
    setEditing(undefined);
  };
  // A save that leaves the term possibly stale opens its "What changed", and the focus goes
  // to its Still accurate when the dialog closes.
  const toStill = useRef<string | null>(null);
  const saved = (entry?: OntologyEntry | null) => {
    refresh();
    if (!entry?.possibly_stale) return;
    const key = termKey(entry);
    toStill.current = key;
    setDisclosed((d) => ({ ...d, [key]: true }));
  };
  const afterDialog = (ev: Event) => {
    const still = toStill.current;
    toStill.current = null;
    const stillButton = still && list.current?.querySelector<HTMLElement>(`[data-still="${CSS.escape(still)}"]`);
    if (stillButton) {
      ev.preventDefault();
      stillButton.focus();
      return;
    }
    const other = opened.current;
    opened.current = null;
    if (!other) return;
    ev.preventDefault();
    const at = (attr: string) => list.current?.querySelector<HTMLElement>(`[${attr}="${CSS.escape(termKey(other))}"]`);
    if (other.status === "tombstoned") return void (at("data-restore") ?? heading())?.focus();
    // Its row's open button, when drawn, is the next dialog's opener and takes the focus back.
    at("data-key")?.focus();
    setEditing(other);
  };

  const empty =
    find.trim() !== ""
      ? docsText("ui.structure.find_none", { text: find.trim() })
      : filter === "retired"
        ? docsText("ui.structure.empty_retired")
        : filter === "stale"
          ? docsText("ui.structure.empty_stale")
          : docsText(registerReason ? "ui.structure.empty_viewer" : "ui.structure.empty");
  return (
    <Panel>
      <SectionHeading
        id={headingId}
        focusable
        label={docsText("ui.structure.heading")}
        level={2}
        caption={docsText("ui.structure.caption")}
      />
      <p className="m-0 text-xs text-text-muted">{docsText("ui.structure.help")}</p>
      <div className="mt-3 flex flex-wrap items-end gap-x-4 gap-y-2">
        <div className="w-56">
          <TextField id="structure-find" label={docsText("ui.structure.find")} value={find} onChange={changeFind} />
        </div>
        <div ref={filterBox}>
          <ChoiceGroup
            inline
            label={docsText("ui.structure.filter")}
            value={filter}
            onChange={changeFilter}
            options={filters(staleCount)}
          />
        </div>
        <Unavailable reason={registerReason}>
          <Button type="secondary" htmlType="button" iconLeft="plus" onClick={() => setEditing(null)}>
            {docsText("ui.structure.add")}
          </Button>
        </Unavailable>
        <DraftFromCode />
      </div>
      <SectionState error={error} loading={data === null} things="the team vocabulary" onRetry={refresh} />
      {/* Until the list is drawn, the arrival of a worklist link waits for the term's row. */}
      {linked && <span hidden data-focus-pending={`term:${linked}`} />}
      {/* Each sentence its own node, so a list emptied under a kept sentence says only that. */}
      <p role="status" className="m-0 mt-2 text-sm text-text-muted">
        {notice && <span>{notice} </span>}
        {data !== null && rows.length === 0 && <span>{empty}</span>}
      </p>
      {rows.length > 0 && (
        <p className="m-0 text-xs text-text-muted">
          {shown.length < rows.length
            ? docsText("ui.structure.terms_shown", { shown: fmtInt(shown.length), n: fmtInt(rows.length) })
            : docsCount("ui.structure.terms", rows.length)}
        </p>
      )}
      <div ref={nav}>
        <ul ref={list} aria-label={docsText("ui.structure.heading")} className="mt-2 space-y-2">
          {shown.map((e) => (
            <TermRow
              key={termKey(e)}
              scope={identity}
              entry={e}
              namesakes={namesakes}
              registerReason={registerReason}
              confirmReason={confirmReason}
              busy={busyKeys.has(termKey(e))}
              expanded={disclosed[termKey(e)] ?? filter === "stale"}
              settled={settled?.key === termKey(e) ? settled : null}
              onEdit={edit}
              onEditKind={editKind}
              onAct={act}
              onToggle={toggle}
              onConfirmed={confirmed}
              onChanged={refresh}
            />
          ))}
        </ul>
      </div>
      {moreLabel && (
        <Button
          type="secondary"
          htmlType="button"
          className="mt-3"
          onClick={() => {
            settle();
            showMore();
          }}
        >
          {moreLabel}
        </Button>
      )}
      {kindOf && (
        <EntityKindEditor
          scope={identity}
          term={kindOf}
          onClose={(saved) => {
            setKindOf(null);
            if (saved) refresh();
          }}
        />
      )}
      {editing !== undefined && (
        <TermDialog
          scope={identity}
          entry={editing}
          entries={entries}
          onClose={() => setEditing(undefined)}
          onSaved={saved}
          onOpenOther={openOther}
          onCloseAutoFocus={afterDialog}
        />
      )}
    </Panel>
  );
}

/** One term's row: its kind, name (the open button, which edits it), status, whether it is
 *  possibly stale, and a relation's origin, inverse and last change; its description, usage
 *  notes, aliases, last confirmation and code refs (each with its state) in full; a possibly
 *  stale term's "What changed" panel, or the sentence of the confirmation that settled it;
 *  and the status changes its status allows: one inline, and a pending term's Reject in the
 *  row's menu, as every row list keeps one action beside its open button. */
const TermRow = memo(function TermRow({
  scope,
  entry: e,
  namesakes,
  registerReason,
  confirmReason,
  busy,
  expanded,
  settled,
  onEdit,
  onEditKind,
  onAct,
  onToggle,
  onConfirmed,
  onChanged,
}: {
  scope: { org: string; namespace: string };
  entry: OntologyEntry;
  namesakes: ReadonlySet<string>;
  registerReason: Reason;
  confirmReason: Reason;
  busy: boolean;
  /** "What changed" is open. */
  expanded: boolean;
  /** The confirmation of this term the page has not read the list again after. */
  settled: Settled | null;
  onEdit: (e: OntologyEntry) => void;
  /** Opens the entity kind editor on an entity type. */
  onEditKind: (e: OntologyEntry) => void;
  onAct: (e: OntologyEntry, action: RowAction) => void;
  onToggle: (key: string) => void;
  onConfirmed: (e: OntologyEntry, answer: ConfirmAnswer) => void;
  onChanged: () => void;
}) {
  const name = e.name;
  const key = termKey(e);
  const panelId = useId();
  const openButton = useRef<HTMLButtonElement>(null);
  // "What changed", or the sentence in its place, is in the row.
  const drawsChange = settled !== null || isStale(e);
  const drewChange = useRef(drawsChange);
  // A re-read that no longer flags the term (another admin confirmed it) removes "What
  // changed" from under the focus: the row's open button takes it.
  useLayoutEffect(() => {
    const dropped = !document.activeElement || document.activeElement === document.body;
    if (drewChange.current && !drawsChange && dropped) openButton.current?.focus();
    drewChange.current = drawsChange;
  }, [drawsChange]);
  const followedRefs = new Map((e.refs ?? []).map((r) => [r.declared, r]));
  const confirmation = lastConfirmation(e.refs);
  // A relation from a server that serves the relation fields.
  const relation = e.kind === "relation_verb" && e.origin !== undefined;
  const [action, label, named]: [RowAction, DocsTextKey, DocsTextKey] =
    e.status === "pending"
      ? ["accept", "ui.structure.accept", "ui.structure.accept_named"]
      : e.status === "accepted"
        ? ["retire", "ui.structure.retire", "ui.structure.retire_named"]
        : e.rejected
          ? ["restore_pending", "ui.structure.restore_pending", "ui.structure.restore_pending_named"]
          : ["restore", "ui.structure.restore", "ui.structure.restore_named"];
  // An entity type's entity kind, added or edited from the row's menu beside a pending term's
  // Reject, so the row keeps one inline action.
  const menu: RowMenuItem[] = [
    ...(e.kind === "entity_type"
      ? [
          {
            label: docsText(e.entity ? "ui.structure.entity_edit" : "ui.structure.entity_add"),
            reason: registerReason,
            onSelect: () => onEditKind(e),
          },
        ]
      : []),
    ...(e.status === "pending"
      ? [
          {
            label: docsText("ui.structure.reject"),
            reason: registerReason,
            disabled: busy,
            onSelect: () => onAct(e, "reject"),
          },
        ]
      : []),
  ];
  return (
    <li>
      <ListRow
        trailing={
          <div className="list-row-control flex shrink-0 items-center gap-2">
            <Unavailable reason={registerReason}>
              <BusyButton
                type="secondary"
                htmlType="button"
                busy={busy}
                aria-label={docsText(named, { name })}
                data-restore={action.startsWith("restore") ? termKey(e) : undefined}
                onClick={() => onAct(e, action)}
              >
                {docsText(label)}
              </BusyButton>
            </Unavailable>
            {menu.length > 0 && <RowMenu name={name} items={menu} />}
          </div>
        }
      >
        <div className="flex min-w-0 flex-wrap items-baseline gap-x-2 gap-y-1">
          <span className="w-24 text-xs text-text-muted">{kindLabel(e.kind)}</span>
          <Unavailable reason={registerReason}>
            <button
              ref={openButton}
              type="button"
              data-row-open=""
              data-key={key}
              // A worklist link's arrival focuses it, and Back returns to it.
              data-focus-key={`term:${key}`}
              aria-label={docsText("ui.structure.edit", { name })}
              className="list-row-open min-w-0 break-all font-mono text-sm text-text"
              onClick={() => onEdit(e)}
            >
              {name}
            </button>
          </Unavailable>
          {relation && (
            <Badge
              text={docsText(e.origin === "seed" ? "ui.structure.relation_seed" : "ui.structure.relation_namespace")}
              state="neutral"
              size="sm"
            />
          )}
          {e.status !== "accepted" && (
            <Badge text={statusWord(e)} state={e.status === "pending" ? "warning" : "neutral"} size="sm" />
          )}
          {isStale(e) && <Badge text={docsText("ui.label.possibly_stale")} state="warning" size="sm" />}
          {e.kind === "entity_type" && e.entity && (
            <Badge text={docsText("ui.structure.entity_kind")} state="info" size="sm" />
          )}
          {relation && e.inverse && (
            <span className="font-mono text-xs text-text-muted">
              {docsText("ui.structure.relation_inverse_shown", { inverse: e.inverse })}
            </span>
          )}
          {relation && (
            <span className="text-xs text-text-muted">
              {e.origin === "seed" ? (
                docsText("ui.structure.relation_no_change")
              ) : (
                <>
                  {docsText("ui.structure.relation_updated")} <ListTime time={e.updated_at} quiet />
                  {e.created_by && ` ${docsText("ui.structure.relation_by", { creator: e.created_by })}`}
                </>
              )}
            </span>
          )}
        </div>
        {e.description && <p className="m-0 mt-1 whitespace-pre-wrap break-words text-xs">{e.description}</p>}
        {e.kind === "entity_type" && e.entity && (
          <p className="m-0 mt-1 break-all font-mono text-xs text-text-muted">{entitySummary(e.entity)}</p>
        )}
        {e.usage_notes && (
          <p className="m-0 mt-1 whitespace-pre-wrap break-words text-xs">
            <span className="text-text-muted">{docsText("ui.structure.row_notes")}</span> {e.usage_notes}
          </p>
        )}
        {!!e.aliases?.length && (
          <p className="m-0 mt-1 break-words text-xs text-text-muted">
            {docsText("ui.structure.row_aliases", { aliases: e.aliases.join(", ") })}
          </p>
        )}
        {/* Kept when the term is flagged again, so its reviewer reads why it was last kept. */}
        {confirmation && <p className="m-0 mt-1 break-words text-xs text-text-muted">{confirmedLine(confirmation)}</p>}
        {(e.code_refs.length > 0 || e.code_refs_hidden > 0) && (
          <div className="mt-1.5 flex flex-wrap items-center gap-1.5">
            {e.code_refs.length > 0 && (
              <ul aria-label={docsText("ui.structure.refs")} className="m-0 flex list-none flex-wrap gap-1.5 p-0">
                {e.code_refs.map((shown, i) => (
                  // The id form: two repositories can share an owner/name, and so a shown ref.
                  <li key={e.code_refs_declared[i] ?? shown} className="max-w-full">
                    <CodeRefChip
                      shown={shown}
                      declared={e.code_refs_declared[i] ?? ""}
                      namesake={namesakes.has(refParts(shown).repo)}
                      followed={followedRefs.get(e.code_refs_declared[i] ?? "")}
                    />
                  </li>
                ))}
              </ul>
            )}
            {e.code_refs_hidden > 0 && (
              <span className="text-xs text-text-muted">
                {docsText("ui.structure.refs_hidden", { n: fmtInt(e.code_refs_hidden) })}
              </span>
            )}
          </div>
        )}
        {settled ? (
          // In place of the panel until the list is read again: the sentence takes the focus,
          // and the commits, which a screen reader would spell out, sit outside it.
          <div className="list-row-control mt-2">
            <p data-settled="" tabIndex={-1} className="m-0 text-sm">
              {settled.sentence}
            </p>
            {settled.commits.length > 0 && (
              <p className="m-0 text-xs text-text-muted">
                {docsText("ui.structure.commits_read", { commits: settled.commits.join(", ") })}
              </p>
            )}
          </div>
        ) : (
          isStale(e) && (
            <div className="list-row-control mt-2">
              <Button
                type="secondary"
                htmlType="button"
                iconLeft={expanded ? "chevron-down" : "chevron-right"}
                aria-expanded={expanded}
                aria-controls={expanded ? panelId : undefined}
                aria-label={docsText("ui.structure.what_changed_named", { name })}
                onClick={() => onToggle(key)}
              >
                {docsText("ui.structure.what_changed")}
              </Button>
              {expanded && (
                <StaleTermPanel
                  id={panelId}
                  scope={scope}
                  entry={e}
                  roleReason={confirmReason}
                  onConfirmed={onConfirmed}
                  onChanged={onChanged}
                />
              )}
            </div>
          )
        )}
      </ListRow>
    </li>
  );
});

// ─── Categories ────────────────────────────────────────────────────────

function Categories({ addReason }: { addReason: Reason }) {
  const identity = useIdentity();
  const { data, error, refresh } = useSection<Category[]>((signal) => listCategories(identity, { signal }));
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [busy, setBusy] = useState(false);
  // A category's id comes from its name and a registration replaces the whole row, so a
  // listed name is not registered again, and the add is refused when the name was
  // registered after this list was read.
  const listed = data?.some((c) => c.name === name.trim()) ?? false;
  const add = async () => {
    setBusy(true);
    try {
      const r = await registerCategory(identity, name.trim(), description.trim(), "absent");
      if (r.written === false) toast(`Already registered with this description: ${name.trim()}`, "info");
      else if (r.ignored_args?.includes("if_match_sha256"))
        toast("Saved. The server that answered is older and did not check for an existing category.", "info");
      else if (r.embedded) toast(`Added ${name.trim()}`, "ok");
      else toast(`Added ${name.trim()}, but category search cannot find it: it could not be indexed`, "info");
      setName("");
      setDescription("");
      refresh();
    } catch (e) {
      if (e instanceof ApiError && e.status === 409 && e.code === "PRECONDITION_FAILED") {
        // What was typed stays: the list read again shows the category that took the name.
        toast("A category of this name was registered since this list was read.", "info");
        refresh();
      } else toastError("Failed", e);
    } finally {
      setBusy(false);
    }
  };
  return (
    <Panel>
      <SectionHeading label="Categories" level={2} caption="The categories agents file memories under." />
      <SectionState error={error} loading={data === null} things="categories" onRetry={refresh} />
      {data?.length === 0 && (
        <p className="mt-2 text-sm text-text-muted">
          {addReason ? "No category yet." : "No category yet. Add one below."}
        </p>
      )}
      <ul className="mt-2 divide-y divide-border">
        {data?.map((c) => (
          <li key={c.category_id} className="flex items-center gap-2 py-1.5">
            <div className="min-w-0 flex-1">
              <div className="text-sm truncate">{c.name}</div>
              {c.description && <div className="text-xs text-text-muted truncate">{c.description}</div>}
            </div>
            <span className="text-xs text-text-muted tabular">
              {c.item_count} {c.item_count === 1 ? "memory" : "memories"}
            </span>
          </li>
        ))}
      </ul>
      {addReason && (
        <div className="mt-3">
          <Unavailable reason={addReason}>
            <Button type="secondary" htmlType="button">
              Add category
            </Button>
          </Unavailable>
        </div>
      )}
      {!addReason && (
        <div className="mt-3 flex flex-wrap items-end gap-2">
          <TextField
            id="category-name"
            label="Name"
            value={name}
            onChange={setName}
            error={listed ? "Already listed" : undefined}
          />
          <TextField id="category-description" label="Description" value={description} onChange={setDescription} />
          <Button
            type="secondary"
            htmlType="button"
            disabled={busy || !name.trim() || listed}
            onClick={() => void add()}
          >
            Add category
          </Button>
        </div>
      )}
    </Panel>
  );
}
