import { useId } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { Label } from "@clickhouse/click-ui/Label";
import { TextField } from "@clickhouse/click-ui/TextField";
import {
  ARCHIVED_ON_HINT,
  ARCHIVED_ON_LABEL,
  ownName,
  PREFERRED_HINT,
  PREFERRED_LABEL,
  preferredEntries,
} from "../lib/sourceArchive";

/**
 * A source's archive as its namespace admin edits it in the Edit card dialog: the date it
 * is archived from and the sources that replace it, typed comma-separated. The dialog holds
 * the values and saves them with the card's other fields. The other sources of the place
 * are offered as replacements; any `namespace/name` may be typed.
 */
export function SourceArchiveFields({
  namespace,
  name,
  siblings,
  date,
  typed,
  onDate,
  onTyped,
  disabled = false,
}: {
  namespace: string;
  name: string;
  /** The names of the place's other sources. */
  siblings: readonly string[];
  /** The date as typed, YYYY-MM-DD; "" for none. */
  date: string;
  /** The replacements as typed. */
  typed: string;
  onDate: (date: string) => void;
  onTyped: (typed: string) => void;
  disabled?: boolean;
}) {
  const id = useId();
  const entries = preferredEntries(typed);
  // A served entry names a source of this place as `namespace/name`.
  const listed = new Set(entries.map((entry) => ownName(entry, namespace)));
  const offered = siblings.filter((sibling) => sibling !== name && !listed.has(sibling));
  return (
    <div className="space-y-3">
      <div>
        <Label htmlFor={`${id}on`} className="mb-1 block">
          {ARCHIVED_ON_LABEL}
        </Label>
        <input
          id={`${id}on`}
          type="date"
          value={date}
          disabled={disabled}
          aria-describedby={`${id}on-hint`}
          onChange={(e) => onDate(e.target.value)}
        />
        <p id={`${id}on-hint`} className="mt-1 text-xs text-text-muted">
          {ARCHIVED_ON_HINT}
        </p>
      </div>
      <div>
        <TextField
          id={`${id}preferred`}
          label={PREFERRED_LABEL}
          value={typed}
          disabled={disabled}
          aria-describedby={`${id}preferred-hint`}
          onChange={onTyped}
        />
        <p id={`${id}preferred-hint`} className="mt-1 text-xs text-text-muted">
          {PREFERRED_HINT}
        </p>
        {offered.length > 0 && (
          <div className="mt-1 flex flex-wrap gap-1">
            {offered.map((sibling) => (
              <Button
                key={sibling}
                type="secondary"
                htmlType="button"
                disabled={disabled}
                onClick={() => onTyped([...entries, sibling].join(", "))}
              >
                {`Add ${sibling}`}
              </Button>
            ))}
          </div>
        )}
      </div>
    </div>
  );
}
