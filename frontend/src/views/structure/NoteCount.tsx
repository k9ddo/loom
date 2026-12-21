import { useEffect, useState } from "react";
import { docsText, type DocsTextKey } from "../../lib/docsText";

/** What a term's usage notes and a confirmation's note hold at most. */
export const NOTE_MAX = 300;
/** How long the counter waits before it speaks. */
const ANNOUNCE_WAIT_MS = 500;

/**
 * A note's counter, "{n} / 300", for its field's `aria-describedby`. It speaks politely near
 * the limit only (50 left, 10 left, at the limit), once a pause shows the count settled, so
 * typing is not read out character by character.
 */
export function NoteCount({ id, length }: { id: string; length: number }) {
  const left = NOTE_MAX - length;
  const mark: DocsTextKey | null =
    left <= 0
      ? "ui.structure.notes_limit"
      : left <= 10
        ? "ui.structure.notes_left_ten"
        : left <= 50
          ? "ui.structure.notes_left_fifty"
          : null;
  const [spoken, setSpoken] = useState<DocsTextKey | null>(null);
  useEffect(() => {
    const wait = window.setTimeout(() => setSpoken(mark), ANNOUNCE_WAIT_MS);
    return () => window.clearTimeout(wait);
  }, [mark]);
  return (
    <>
      <p id={id} className="m-0 text-xs text-text-muted tabular-nums">
        {docsText("ui.structure.notes_count", { n: String(length) })}
      </p>
      <span className="sr-only" aria-live="polite">
        {spoken && docsText(spoken)}
      </span>
    </>
  );
}
