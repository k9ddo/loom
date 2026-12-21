import { useEffect, useRef, useState, type KeyboardEvent, type ReactNode } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { TextField } from "@clickhouse/click-ui/TextField";
import type { CodeRepoSummary } from "../../api/code";
import { refFiles, refSymbols } from "../../api/structure";
import { docsText } from "../../lib/docsText";
import { repoLabel } from "../../lib/trunkRepository";
import { described, fieldError } from "../../components/ui/fieldError";

/** A repository a ref can name: what a pick writes before the `:`, and its trunk code
 *  namespace, which the path and symbol steps read. */
export interface RefRepo {
  label: string;
  namespace: string;
}

/** The trunks among `code.repos` rows the caller can read, each written as `owner/name`, or
 *  as `host/owner/name` where two of them share an owner/name. */
export function refRepos(rows: readonly CodeRepoSummary[]): RefRepo[] {
  const trunks = rows.filter((r) => r.readable !== false && r.namespace === r.primary_namespace);
  const labels = trunks.map((r) => repoLabel(r.repo));
  return trunks.map((r, i) => ({
    label: labels.indexOf(labels[i]) !== labels.lastIndexOf(labels[i]) && r.repo_key ? r.repo_key : labels[i],
    namespace: r.namespace,
  }));
}

/** How long typing pauses before a lookup, as the other name pickers wait. */
const WAIT_MS = 200;
const SHOWN = 20;

/** The suggestions for `text`, by the step it is at: the repository before any `:`, a path
 *  under the written prefix after it, a symbol of that file after `#`. A step the text names
 *  no known repository for has none. `outline` keeps each file's symbols, read once. */
async function suggestions(
  text: string,
  org: string,
  repos: readonly RefRepo[],
  outline: Map<string, Promise<string[]>>,
  signal: AbortSignal,
): Promise<string[]> {
  const hash = text.indexOf("#");
  const head = hash < 0 ? text : text.slice(0, hash);
  const colon = head.lastIndexOf(":");
  if (colon < 0) {
    const typed = text.trim().toLowerCase();
    if (hash >= 0 || !typed) return [];
    return repos.filter((r) => r.label.toLowerCase().includes(typed)).map((r) => `${r.label}:`);
  }
  const written = head.slice(0, colon);
  const repo = repos.find((r) => r.label.toLowerCase() === written.toLowerCase());
  const path = head.slice(colon + 1);
  if (!repo || !path) return [];
  if (hash < 0) return (await refFiles(org, repo.namespace, path, { signal })).map((p) => `${written}:${p}`);
  const key = `${repo.namespace}\n${path}`;
  let read = outline.get(key);
  if (!read) {
    // Not tied to `signal`: the next keystroke after `#` reads the same file.
    read = refSymbols(org, repo.namespace, path);
    outline.set(key, read);
    read.catch(() => outline.delete(key));
  }
  const typed = text.slice(hash + 1).toLowerCase();
  return (await read).filter((name) => name.toLowerCase().includes(typed)).map((name) => `${head}#${name}`);
}

/**
 * One code ref of the term dialog: a WAI-ARIA combobox with a listbox popup (focus stays on
 * the field, `aria-activedescendant` names the option), as `EntityNamePicker` is. 200 ms
 * after a keystroke it suggests, in three steps, a repository the caller can read (from
 * `code.repos`), a path under the written prefix (`code.files`) and, after `#`, a symbol the
 * file defines (`code.outline`); an answer older than the newest request is dropped. The
 * suggestions are suggestions only: a lookup never marks the ref valid or invalid, since
 * the server's rules (the namespace's one repository, owner/name ambiguity, a kept ref
 * whose code moved) are the register's to apply at save. Escape closes the list until the
 * next keystroke; a stored ref reads nothing until it is typed in. A stored ref's state is
 * its `note`, which describes the field, with an `action` beside it.
 */
export function CodeRefField({
  id,
  n,
  value,
  error,
  note,
  action,
  org,
  repos,
  onChange,
  onRemove,
}: {
  id: string;
  /** Its place in the list, from 1. */
  n: number;
  value: string;
  error?: string;
  note?: string;
  action?: ReactNode;
  org: string;
  repos: readonly RefRepo[];
  onChange: (text: string) => void;
  onRemove: () => void;
}) {
  // The text typed last, null until a keystroke and after a pick: only typing looks up.
  const [query, setQuery] = useState<string | null>(null);
  const [options, setOptions] = useState<string[]>([]);
  const [hi, setHi] = useState(0);
  const [closed, setClosed] = useState(false);
  const outline = useRef(new Map<string, Promise<string[]>>());
  const asked = useRef(0);
  useEffect(() => {
    setOptions([]);
    setHi(0);
    if (query === null) return;
    const ctl = new AbortController();
    const mine = ++asked.current;
    const wait = window.setTimeout(() => {
      suggestions(query, org, repos, outline.current, ctl.signal)
        .then((found) => mine === asked.current && setOptions(found.filter((o) => o !== query).slice(0, SHOWN)))
        // A lookup that fails offers nothing: it never says the ref is wrong.
        .catch(() => undefined);
    }, WAIT_MS);
    return () => {
      window.clearTimeout(wait);
      ctl.abort();
    };
  }, [query, org, repos]);

  const open = options.length > 0 && !closed;
  const pick = (option: string) => {
    onChange(option);
    setQuery(null);
  };
  const onKey = (e: KeyboardEvent<HTMLInputElement>) => {
    if (!open) return;
    if (e.key === "ArrowDown") setHi((h) => Math.min(h + 1, options.length - 1));
    else if (e.key === "ArrowUp") setHi((h) => Math.max(h - 1, 0));
    else if (e.key === "Enter") pick(options[hi]);
    else if (e.key === "Escape") setClosed(true);
    else return;
    // Enter picks rather than submits the form (the dialog keeps Escape for the list itself).
    e.preventDefault();
  };
  const label = docsText("ui.structure.ref", { n: String(n) });
  const listId = `${id}-list`;
  return (
    <div className="space-y-1">
      <div className="flex items-end gap-2">
        <div className="min-w-0 flex-1">
          <TextField
            id={id}
            label={label}
            role="combobox"
            aria-expanded={open}
            aria-controls={listId}
            aria-autocomplete="list"
            aria-activedescendant={open ? `${id}-${hi}` : undefined}
            value={value}
            onChange={(text) => {
              onChange(text);
              setQuery(text);
              setClosed(false);
            }}
            onKeyDown={onKey}
            onBlur={() => setClosed(true)}
            autoComplete="off"
            spellCheck={false}
            {...(note ? described(`${id}-note`, fieldError(`${id}-error`, error)) : fieldError(`${id}-error`, error))}
          />
        </div>
        <Button
          type="empty"
          htmlType="button"
          aria-label={docsText("ui.structure.ref_remove", { n: String(n) })}
          onClick={onRemove}
        >
          {docsText("ui.structure.ref_remove_short")}
        </Button>
      </div>
      {(note || action) && (
        <div className="flex flex-wrap items-center gap-2">
          {note && (
            <p id={`${id}-note`} className="m-0 text-xs text-text-muted">
              {note}
            </p>
          )}
          {action}
        </div>
      )}
      <ul
        id={listId}
        // biome-ignore lint/a11y/noNoninteractiveElementToInteractiveRole: APG combobox with a listbox popup — focus stays on the input, aria-activedescendant names the option
        role="listbox"
        aria-label={label}
        hidden={!open}
        className="m-0 max-h-56 list-none overflow-auto rounded-lg border border-border p-0 text-xs"
      >
        {options.map((option, i) => (
          // biome-ignore lint/a11y/useFocusableInteractive: APG combobox option — never focused itself, the input points at it with aria-activedescendant
          <li
            key={option}
            id={`${id}-${i}`}
            // biome-ignore lint/a11y/noNoninteractiveElementToInteractiveRole: APG combobox option inside the listbox above
            role="option"
            aria-selected={i === hi}
            onMouseDown={(e) => {
              e.preventDefault();
              pick(option);
            }}
            onMouseEnter={() => setHi(i)}
            className={`cursor-pointer break-all px-2.5 py-1.5 font-mono ${i === hi ? "bg-surface-2" : ""}`}
          >
            {option}
          </li>
        ))}
      </ul>
    </div>
  );
}
