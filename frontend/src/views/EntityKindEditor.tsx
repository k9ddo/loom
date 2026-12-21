/**
 * Settings → Structure → an entity type's entity kind: the form over its identity spec
 * (`EntitySpec`), empty for a type without one or filled from the stored spec. A save
 * registers the type again with `entity` and nothing else changed. A 422 shows each of its
 * `refusals` at its field; any other failure, a 503 while the servers finish an upgrade
 * included, shows one line under the form, which keeps its values and resends nothing.
 */
import { useId, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { TextField } from "@clickhouse/click-ui/TextField";
import {
  registerOntologyTerm,
  type EntityMatchKey,
  type EntitySpec,
  type EntitySpecRefusal,
  type OntologyEntry,
} from "../api/structure";
import { Alert } from "../components/ui";
import { fieldError } from "../components/ui/fieldError";
import { Modal, ModalFooter } from "../components/ui/Modal";
import { toast } from "../components/Toast";
import { docsText } from "../lib/docsText";
import { errorLine } from "../lib/errorWords";
import { ApiError } from "../lib/errors";

/** The spec's top-level fields a refusal is shown under. */
type Spot =
  | "key_pattern"
  | "names"
  | "match_keys"
  | "context"
  | "identity_attributes"
  | "tie_rule"
  | "suggest_min_score"
  | "person";
const SPOTS: ReadonlySet<string> = new Set<Spot>([
  "key_pattern",
  "names",
  "match_keys",
  "context",
  "identity_attributes",
  "tie_rule",
  "suggest_min_score",
  "person",
]);

interface Form {
  keyPattern: string;
  names: string;
  matchKeys: EntityMatchKey[];
  context: string;
  attributes: string;
  tieContext: string;
  windowS: string;
  minScore: string;
  person: boolean;
}

const list = (items: string[]) => items.join(", ");
const items = (text: string) =>
  text
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);

function formOf(spec: EntitySpec | null | undefined): Form {
  return {
    keyPattern: spec?.key_pattern ?? "",
    names: list(spec?.names ?? []),
    matchKeys: spec?.match_keys.map((m) => ({ ...m })) ?? [],
    context: list(spec?.context ?? []),
    attributes: list(spec?.identity_attributes ?? []),
    tieContext: spec?.tie_rule.context ?? "",
    windowS: String(spec?.tie_rule.window_s ?? 0),
    minScore: String(spec?.suggest_min_score ?? 0.8),
    person: spec?.person ?? false,
  };
}

function specOf(f: Form): EntitySpec {
  return {
    key_pattern: f.keyPattern.trim(),
    names: items(f.names),
    match_keys: f.matchKeys.filter((m) => m.name.trim()).map((m) => ({ name: m.name.trim(), contact: m.contact })),
    context: items(f.context),
    identity_attributes: items(f.attributes),
    tie_rule: { context: f.tieContext.trim() || null, window_s: Number(f.windowS) || 0 },
    suggest_min_score: Number(f.minScore) || 0.8,
    person: f.person,
  };
}

/** The refusals of a 422 by the field they are shown under: the spec's own checks list
 *  them in `refusals`, the input model's in `errors` (each with its `loc`). */
function refusalsOf(err: unknown): Partial<Record<Spot, string>> | null {
  if (!(err instanceof ApiError) || err.status !== 422) return null;
  const out: Partial<Record<Spot, string>> = {};
  const put = (path: string, message: string) => {
    const spot = path.replace(/^entity\./, "").split(/[.[]/)[0];
    if (SPOTS.has(spot)) out[spot as Spot] = out[spot as Spot] ? `${out[spot as Spot]} ${message}` : message;
  };
  const refusals = err.detail.refusals;
  if (Array.isArray(refusals)) {
    for (const r of refusals as EntitySpecRefusal[]) put(String(r.field), String(r.message));
  }
  const errors = err.detail.errors;
  if (Array.isArray(errors)) {
    for (const e of errors as { loc?: unknown[]; msg?: string }[]) {
      const loc = (e.loc ?? []).map(String);
      const at = loc.indexOf("entity");
      if (at >= 0 && loc[at + 1]) put(`entity.${loc[at + 1]}`, String(e.msg ?? ""));
    }
  }
  return Object.keys(out).length ? out : null;
}

export function EntityKindEditor({
  scope,
  term,
  onClose,
}: {
  scope: { org: string; namespace: string };
  term: OntologyEntry;
  onClose: (saved: boolean) => void;
}) {
  const id = useId();
  const [form, setForm] = useState<Form>(() => formOf(term.entity));
  const [busy, setBusy] = useState(false);
  const [refused, setRefused] = useState<Partial<Record<Spot, string>>>({});
  const [failed, setFailed] = useState<string | null>(null);
  const edit = (change: Partial<Form>) => setForm((f) => ({ ...f, ...change }));
  const editKey = (i: number, change: Partial<EntityMatchKey>) =>
    edit({ matchKeys: form.matchKeys.map((m, j) => (j === i ? { ...m, ...change } : m)) });
  const ready = form.keyPattern.trim() !== "" && !busy;

  const save = async () => {
    if (!ready) return;
    setBusy(true);
    setRefused({});
    setFailed(null);
    try {
      await registerOntologyTerm(scope, term, { entity: specOf(form) });
      toast(docsText("ui.structure.saved", { name: term.name }), "ok");
      onClose(true);
    } catch (e) {
      const at = refusalsOf(e);
      if (at) setRefused(at);
      else setFailed(errorLine(e));
      setBusy(false);
    }
  };

  const title = `${docsText(term.entity ? "ui.structure.entity_edit" : "ui.structure.entity_add")}: ${term.name}`;
  return (
    <Modal
      open
      onOpenChange={(v) => !v && onClose(false)}
      title={title}
      description="What identifies a record of this kind. Values are never stored here: match keys are kept as keyed hashes."
      className="w-full max-w-[640px]"
    >
      <form
        onSubmit={(e) => {
          e.preventDefault();
          void save();
        }}
      >
        <div className="space-y-4">
          <TextField
            id={`${id}key`}
            label="Key pattern (RE2, matched in full)"
            value={form.keyPattern}
            onChange={(keyPattern) => edit({ keyPattern })}
            maxLength={256}
            {...fieldError(`${id}key-error`, refused.key_pattern)}
          />
          <TextField
            id={`${id}names`}
            label="Name fields (comma-separated)"
            value={form.names}
            onChange={(names) => edit({ names })}
            {...fieldError(`${id}names-error`, refused.names)}
          />
          <fieldset className="space-y-2">
            <legend className="mb-1 text-sm text-text">Match keys</legend>
            {form.matchKeys.map((m, i) => (
              <div key={i} className="flex flex-wrap items-end gap-2">
                <TextField
                  id={`${id}match-${i}`}
                  label={`Match key ${i + 1}`}
                  value={m.name}
                  onChange={(name) => editKey(i, { name })}
                  maxLength={32}
                />
                <Checkbox
                  label="Contact"
                  checked={m.contact}
                  onCheckedChange={(c) => editKey(i, { contact: c === true })}
                />
                <Button
                  type="empty"
                  htmlType="button"
                  iconLeft="trash"
                  aria-label={`Remove match key ${i + 1}`}
                  onClick={() => edit({ matchKeys: form.matchKeys.filter((_, j) => j !== i) })}
                />
              </div>
            ))}
            {refused.match_keys && (
              <p role="alert" className="m-0 text-xs text-danger">
                {refused.match_keys}
              </p>
            )}
            {form.matchKeys.length < 8 && (
              <Button
                type="empty"
                htmlType="button"
                iconLeft="plus"
                onClick={() => edit({ matchKeys: [...form.matchKeys, { name: "", contact: false }] })}
              >
                Add a match key
              </Button>
            )}
          </fieldset>
          <TextField
            id={`${id}context`}
            label="Context attributes (comma-separated)"
            value={form.context}
            onChange={(context) => edit({ context })}
            {...fieldError(`${id}context-error`, refused.context)}
          />
          <TextField
            id={`${id}attributes`}
            label="Identity attributes (comma-separated)"
            value={form.attributes}
            onChange={(attributes) => edit({ attributes })}
            {...fieldError(`${id}attributes-error`, refused.identity_attributes)}
          />
          <div className="flex flex-wrap gap-4">
            <TextField
              id={`${id}tie`}
              label="Tie broken by context attribute"
              value={form.tieContext}
              onChange={(tieContext) => edit({ tieContext })}
              {...fieldError(`${id}tie-error`, refused.tie_rule)}
            />
            <TextField
              id={`${id}window`}
              label="Recency lead to win a tie (seconds)"
              value={form.windowS}
              onChange={(windowS) => edit({ windowS })}
              inputMode="numeric"
            />
            <TextField
              id={`${id}score`}
              label="Lowest suggestion score (0.5 to 1)"
              value={form.minScore}
              onChange={(minScore) => edit({ minScore })}
              inputMode="decimal"
              {...fieldError(`${id}score-error`, refused.suggest_min_score)}
            />
          </div>
          <Checkbox
            label="Records of this kind are people"
            checked={form.person}
            onCheckedChange={(c) => edit({ person: c === true })}
          />
          {refused.person && (
            <p role="alert" className="m-0 text-xs text-danger">
              {refused.person}
            </p>
          )}
          {failed && <Alert role="alert" state="danger" text={failed} />}
        </div>
        <ModalFooter>
          <Button type="secondary" htmlType="button" onClick={() => onClose(false)}>
            Cancel
          </Button>
          <Button type="primary" htmlType="submit" disabled={!ready} loading={busy}>
            Save
          </Button>
        </ModalFooter>
      </form>
    </Modal>
  );
}

/** The line a row shows under an entity type with a spec: its key pattern, its match keys
 *  (a contact key tagged) and its context. */
export function entitySummary(spec: EntitySpec): string {
  const parts = [docsText("ui.structure.entity_summary", { pattern: spec.key_pattern })];
  if (spec.match_keys.length) {
    const keys = spec.match_keys
      .map((m) => (m.contact ? `${m.name} (${docsText("ui.structure.entity_contact")})` : m.name))
      .join(", ");
    parts.push(docsText("ui.structure.entity_match_keys", { keys }));
  }
  if (spec.context.length) parts.push(docsText("ui.structure.entity_context", { context: spec.context.join(", ") }));
  return parts.join(" · ");
}
