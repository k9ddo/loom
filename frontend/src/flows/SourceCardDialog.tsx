import { useId, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { TextAreaField } from "@clickhouse/click-ui/TextAreaField";
import { TextField } from "@clickhouse/click-ui/TextField";
import { readSourceItems, type CardLintFinding, type CatalogItem } from "../api/catalog";
import { inspectKnowledgeSource, updateKnowledgeSource } from "../api/knowledgeSources";
import { Alert, Chip, ChoiceGroup, Loading, SectionHeading } from "../components/ui";
import { BusyButton } from "../components/ui/BusyButton";
import { Modal, ModalFooter } from "../components/ui/Modal";
import { afterSave, cardChanges, draftOf, storedCard, type CardDraft, type StoredCard } from "../lib/cardEdit";
import {
  adviceWords,
  AUTHORITY_WORDS,
  CARD_FIELD_LABELS,
  DESCRIPTION_MAX,
  ITEM_DESCRIPTION_MAX,
  TAGS_MAX,
  tagProblem,
  taggable,
} from "../lib/catalogCard";
import { ApiError, errorRequestId } from "../lib/errors";
import { humanizeError } from "../lib/errorWords";
import { fmtInt } from "../lib/format";
import { isRecord } from "../lib/guards";
import { useAbortableEffect } from "../lib/hooks";
import { notApplied, NotAppliedError, requireApplied } from "../lib/notApplied";
import { isOpAbsent } from "../lib/opAbsent";
import { SourceArchiveFields } from "./SourceArchiveFields";

/** The item rows a page of the dialog shows. */
export const ITEM_PAGE = 50;

/** The refusals of a card write whose findings the dialog lists under the server's words. */
const CARD_REFUSALS = new Set([
  "description_lint",
  "tag_syntax",
  "reserved_prefix",
  "too_many_tags",
  "item_not_taggable",
  "too_many_items",
]);

const AUTHORITY_OPTIONS = Object.entries(AUTHORITY_WORDS).map(([value, w]) => ({
  value,
  label: w.word,
  hint: w.title,
}));

const isFinding = (f: unknown): f is CardLintFinding =>
  isRecord(f) && typeof f.rule === "string" && typeof f.field === "string" && typeof f.detail === "string";

/** "Saved with 2 advisory findings". */
export const savedWithAdvice = (n: number) => `Saved with ${n} advisory ${n === 1 ? "finding" : "findings"}.`;

/** A read's failure in words, with its request id in mono when the words do not say it. */
function ReadFailure({ lead, error }: { lead: string; error: unknown }) {
  const words = humanizeError(error, { read: true });
  const id = errorRequestId(error);
  return (
    <div role="alert" className="text-sm">
      <p className="text-danger">{`${lead} ${words}`}</p>
      {id && !words.includes(id) && <p className="font-mono text-xs text-text-muted">{`request id ${id}`}</p>}
    </div>
  );
}

/** Findings as rows: their words, the field and the matched text, the rule id in mono. */
function Findings({ findings, label }: { findings: readonly CardLintFinding[]; label: string }) {
  return (
    <ul aria-label={label} className="space-y-0.5 text-sm">
      {findings.map((f) => (
        <li key={`${f.rule}/${f.field}/${f.detail}`}>
          {`${adviceWords(f.rule)} · `}
          <span>{f.field}</span>
          {" · "}
          <span>{f.detail}</span> <span className="font-mono text-xs text-text-muted">{f.rule}</span>
        </li>
      ))}
    </ul>
  );
}

/**
 * A source's card as its namespace admin edits it: the description, the tags, the
 * authority grade, the examples, the archive and each item's description and tags (tags on
 * a taggable item type only). The stored card is read with the source's details and the
 * item rows from the card's items, side by side; a failed item read leaves the other
 * fields editable. Save sends only the changed fields, in one card change. A refusing
 * finding is shown under the server's words and nothing is saved; advice is shown before
 * the dialog closes. A server a release behind that ignores a field names it, and the
 * draft stays.
 */
export function SourceCardDialog({
  org,
  namespace,
  name,
  siblings = [],
  layer = "dialog",
  onSaved,
  onClose,
}: {
  org: string;
  namespace: string;
  name: string;
  /** The names of the place's other sources, offered as the source's replacements. */
  siblings?: readonly string[];
  /** Opened over the source's details: one layer up. */
  layer?: "dialog" | "confirm";
  /** The server stored some of a save. */
  onSaved?: () => void;
  onClose: () => void;
}) {
  const id = useId();
  const [stored, setStored] = useState<StoredCard | null>(null);
  const [draft, setDraft] = useState<CardDraft | null>(null);
  const [readError, setReadError] = useState<unknown>(null);
  const [items, setItems] = useState<{ items: CatalogItem[]; cut: boolean } | null>(null);
  const [itemsError, setItemsError] = useState<unknown>(null);
  useAbortableEffect(
    (signal, live) => {
      inspectKnowledgeSource({ org, namespace }, name, { signal }).then(
        (detail) => {
          if (!live()) return;
          const card = storedCard(detail.card);
          setStored(card);
          setDraft(draftOf(card));
        },
        (e) => live() && setReadError(e),
      );
      readSourceItems({ org, namespace }, name, { signal }).then(
        (read) => live() && setItems(read),
        (e) => live() && setItemsError(e),
      );
    },
    [org, namespace, name],
  );
  const [tagTyped, setTagTyped] = useState("");
  const [filter, setFilter] = useState("");
  const [page, setPage] = useState(0);
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<unknown>(null);
  const [advice, setAdvice] = useState<CardLintFinding[] | null>(null);

  const { changes, problem } = stored && draft ? cardChanges(stored, draft) : { changes: {}, problem: "" };
  const sent = Object.keys(changes);
  const edit = (patch: Partial<CardDraft>) => {
    setDraft((d) => (d ? { ...d, ...patch } : d));
    setAdvice(null);
  };

  const tag = tagTyped.trim();
  const tagIssue = !tag
    ? ""
    : draft?.tags.includes(tag)
      ? "The card has this tag."
      : (draft?.tags.length ?? 0) >= TAGS_MAX
        ? `At most ${TAGS_MAX} tags.`
        : tagProblem(tag);
  const addTag = () => {
    if (!draft || !tag || tagIssue) return;
    edit({ tags: [...draft.tags, tag] });
    setTagTyped("");
  };

  const needle = filter.trim().toLocaleLowerCase();
  const matched = (items?.items ?? []).filter(
    (item) =>
      !needle || item.name.toLocaleLowerCase().includes(needle) || item.key.toLocaleLowerCase().includes(needle),
  );
  const pages = Math.max(1, Math.ceil(matched.length / ITEM_PAGE));
  const at = Math.min(page, pages - 1);
  const rows = matched.slice(at * ITEM_PAGE, (at + 1) * ITEM_PAGE);

  const save = async () => {
    if (!stored || !sent.length || problem) return;
    setBusy(true);
    setFailure(null);
    setAdvice(null);
    try {
      const answer = await updateKnowledgeSource({ org, namespace }, name, changes);
      const missed = notApplied(answer, sent);
      const someStored = missed.length < sent.length;
      if (someStored) {
        setStored(afterSave(stored, changes, missed));
        onSaved?.();
      }
      requireApplied("knowledge.source.update", answer, sent, {
        labels: CARD_FIELD_LABELS,
        ...(someStored && { stored: "Saved", then: "Try again after the upgrade." }),
      });
      const advised = (answer.card?.card_lint ?? []).filter((f) => f.action === "advise");
      if (advised.length) setAdvice(advised);
      else onClose();
    } catch (e) {
      setFailure(e);
    } finally {
      setBusy(false);
    }
  };

  const refusal =
    failure instanceof ApiError && failure.status === 422 && CARD_REFUSALS.has(String(failure.detail.reason))
      ? failure
      : null;
  const refused = refusal && Array.isArray(refusal.detail.findings) ? refusal.detail.findings.filter(isFinding) : [];
  const off = busy || !draft;
  // A server without the catalogue lists no item: the section is left out.
  const itemsAbsent = isOpAbsent(itemsError);

  return (
    <Modal
      open
      onOpenChange={(v) => !v && onClose()}
      title={`Edit card: ${name}`}
      layer={layer}
      className="w-full max-w-[720px]"
    >
      {!!readError && <ReadFailure lead="Couldn't load the card." error={readError} />}
      {!readError && !draft && <Loading label="Loading the card" />}
      {stored && draft && (
        <div className="space-y-5">
          <div>
            <TextAreaField
              id={`${id}description`}
              label="Description"
              value={draft.description}
              maxLength={DESCRIPTION_MAX}
              rows={4}
              disabled={off}
              aria-describedby={`${id}description-hint`}
              onChange={(description) => edit({ description })}
            />
            <p id={`${id}description-hint`} className="mt-1 text-xs text-text-muted">
              {`What the source holds, what its dates mean and where it stops. ${draft.description.length} / ${DESCRIPTION_MAX}`}
            </p>
          </div>
          <div className="space-y-1">
            <div className="flex items-end gap-2">
              <div className="min-w-0 flex-1">
                <TextField
                  id={`${id}tag`}
                  label="Tags"
                  value={tagTyped}
                  disabled={off}
                  placeholder="team:billing"
                  error={tagIssue || undefined}
                  aria-describedby={`${id}tag-hint`}
                  onChange={setTagTyped}
                  onKeyDown={(e) => {
                    if (e.key !== "Enter") return;
                    e.preventDefault();
                    addTag();
                  }}
                />
              </div>
              <Button
                type="secondary"
                htmlType="button"
                disabled={off}
                aria-disabled={!tag || !!tagIssue || undefined}
                onClick={addTag}
              >
                Add tag
              </Button>
            </div>
            <p id={`${id}tag-hint`} className="text-xs text-text-muted">
              {`At most ${TAGS_MAX}, each prefix:value.`}
            </p>
            {draft.tags.length > 0 && (
              <div className="flex flex-wrap gap-1">
                {draft.tags.map((t) => (
                  <Chip
                    key={t}
                    label={t}
                    outline
                    mono
                    disabled={off}
                    onRemove={() => edit({ tags: draft.tags.filter((x) => x !== t) })}
                  />
                ))}
              </div>
            )}
          </div>
          <ChoiceGroup
            label="Authority"
            value={draft.authority}
            disabled={off}
            options={AUTHORITY_OPTIONS}
            onChange={(authority) => edit({ authority })}
          />
          <div>
            <TextAreaField
              id={`${id}examples`}
              label="Examples"
              value={draft.examples}
              rows={6}
              disabled={off}
              className="font-mono"
              placeholder='[{"query": "…", "tags": [], "fields": []}]'
              error={problem || undefined}
              aria-describedby={`${id}examples-hint`}
              onChange={(examples) => edit({ examples })}
            />
            <p id={`${id}examples-hint`} className="mt-1 text-xs text-text-muted">
              A JSON list of up to 5 questions the source answers. Each runs as a plain reader of the namespace.
            </p>
          </div>
          <section className="space-y-2">
            <SectionHeading label="Archive" level={3} />
            <SourceArchiveFields
              namespace={namespace}
              name={name}
              siblings={siblings}
              date={draft.archived_on}
              typed={draft.preferred}
              disabled={off}
              onDate={(archived_on) => edit({ archived_on })}
              onTyped={(preferred) => edit({ preferred })}
            />
          </section>
          {!itemsAbsent && (
            <section className="space-y-2">
              <SectionHeading label="Items" level={3} count={items ? items.items.length : undefined} />
              {!!itemsError && !itemsAbsent && <ReadFailure lead="Couldn't load the items." error={itemsError} />}
              {!itemsError && !items && <Loading label="Loading the items" />}
              {items && items.items.length === 0 && <p className="text-sm text-text-muted">No item to describe.</p>}
              {items && items.items.length > 0 && (
                <>
                  <TextField
                    id={`${id}filter`}
                    label="Filter items"
                    value={filter}
                    onChange={(v) => {
                      setFilter(v);
                      setPage(0);
                    }}
                  />
                  <ul className="divide-y divide-border">
                    {rows.map((item) => (
                      <li key={item.key} className="space-y-1 py-2">
                        <div className="flex flex-wrap items-baseline gap-x-2 text-sm">
                          <span className="font-medium">{item.name}</span>
                          <span className="font-mono text-xs text-text-muted">{item.key}</span>
                        </div>
                        <TextField
                          aria-label={`Description of ${item.name}`}
                          value={draft.item_descriptions[item.key] ?? stored.item_descriptions[item.key] ?? ""}
                          maxLength={ITEM_DESCRIPTION_MAX}
                          disabled={off}
                          onChange={(text) =>
                            edit({ item_descriptions: { ...draft.item_descriptions, [item.key]: text } })
                          }
                        />
                        {taggable(item.key) && (
                          <TextField
                            aria-label={`Tags of ${item.name}`}
                            value={draft.item_tags[item.key] ?? (stored.item_tags[item.key] ?? []).join(", ")}
                            placeholder="team:billing, topic:incidents"
                            disabled={off}
                            onChange={(typed) => edit({ item_tags: { ...draft.item_tags, [item.key]: typed } })}
                          />
                        )}
                      </li>
                    ))}
                  </ul>
                  <div className="flex flex-wrap items-center gap-2 text-sm">
                    <span className="text-text-muted" aria-live="polite">
                      {matched.length
                        ? `Items ${fmtInt(at * ITEM_PAGE + 1)}–${fmtInt(at * ITEM_PAGE + rows.length)} of ${fmtInt(matched.length)}`
                        : "No item matches the filter."}
                    </span>
                    {pages > 1 && (
                      <>
                        <Button type="secondary" htmlType="button" disabled={at === 0} onClick={() => setPage(at - 1)}>
                          Previous
                        </Button>
                        <Button
                          type="secondary"
                          htmlType="button"
                          disabled={at >= pages - 1}
                          onClick={() => setPage(at + 1)}
                        >
                          Next
                        </Button>
                      </>
                    )}
                  </div>
                  {items.cut && (
                    <p className="text-xs text-text-muted">More items than this dialog reads: only these are listed.</p>
                  )}
                </>
              )}
            </section>
          )}
          {!!failure && (
            <div className="space-y-1">
              <Alert
                role="alert"
                state={failure instanceof NotAppliedError ? "warning" : "danger"}
                text={refusal ? refusal.serverMessage : humanizeError(failure)}
              />
              {refused.length > 0 && <Findings findings={refused} label="Refusing findings" />}
            </div>
          )}
          {advice && (
            <div className="space-y-1" role="status">
              <p className="text-sm">{savedWithAdvice(advice.length)}</p>
              <Findings findings={advice} label="Advisory findings" />
            </div>
          )}
        </div>
      )}
      <ModalFooter>
        <Button type="secondary" htmlType="button" onClick={onClose}>
          {advice ? "Close" : "Cancel"}
        </Button>
        {draft && (
          <BusyButton
            type="primary"
            htmlType="button"
            busy={busy}
            aria-disabled={!sent.length || !!problem || undefined}
            onClick={() => void save()}
          >
            Save
          </BusyButton>
        )}
      </ModalFooter>
    </Modal>
  );
}
