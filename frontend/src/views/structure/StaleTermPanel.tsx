import { useEffect, useId, useRef, useState, type KeyboardEvent } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { TextAreaField } from "@clickhouse/click-ui/TextAreaField";
import {
  STALE_STATES,
  busyWaitS,
  confirmOntology,
  isRepositoryBusy,
  type ConfirmAnswer,
  type OntologyEntry,
  type OntologyRef,
} from "../../api/structure";
import { CopyButton } from "../../components/CopyButton";
import { DiffView } from "../../components/DiffView";
import { Unavailable } from "../../components/ui";
import { BusyButton } from "../../components/ui/BusyButton";
import { parseChTime } from "../../lib/chTime";
import { docsText, shortCommit } from "../../lib/docsText";
import { ApiError } from "../../lib/errors";
import { humanizeError } from "../../lib/errorWords";
import { listTime } from "../../lib/format";
import { isRecord } from "../../lib/guards";
import { useMounted } from "../../lib/hooks";
import { isOpAbsent } from "../../lib/opAbsent";
import { refParts, refStateLine } from "./CodeRefChip";
import { NOTE_MAX, NoteCount } from "./NoteCount";

const t = docsText;
/** How long a confirmation runs before the panel says it waits for a check: a check holds a
 *  repository for up to one slice, and the server waits up to 10 s for it. */
const WAITING_AFTER_MS = 2000;

/** The newest confirmation among a term's refs; null when none was ever confirmed. */
export function lastConfirmation(refs: readonly OntologyRef[] = []): OntologyRef | null {
  const at = (r: OntologyRef) => parseChTime(r.confirmed_at)?.getTime() ?? 0;
  return refs.reduce<OntologyRef | null>((newest, r) => (at(r) > (newest ? at(newest) : 0) ? r : newest), null);
}

/** "Last confirmed by {who}, {when}: {note}", without the note when it is empty. */
export function confirmedLine(r: OntologyRef): string {
  const words = { who: r.confirmed_by, when: listTime(r.confirmed_at), note: r.confirmed_note };
  return t(r.confirmed_note ? "ui.structure.last_confirmed_note" : "ui.structure.last_confirmed", words);
}

/** The refs a 409 names as changed at a commit the person did not read. */
function unseenOf(e: ApiError): { ref: string; commit: string }[] {
  const unseen = Array.isArray(e.detail.unseen) ? e.detail.unseen.filter(isRecord) : [];
  return unseen.map((u) => ({ ref: String(u.ref ?? ""), commit: String(u.commit ?? "") }));
}

/**
 * What changed in a possibly stale term's code, inside its row behind "What changed": each
 * stale ref's state, its old and new place, its signature and its members before and now, and
 * the commit of the change, as plain text with a copy button (a focusable sha would be a tab
 * stop with no action, read as 40 characters). Still accurate opens a form under it, whose
 * Confirm sends every commit the panel shows as read; it is unavailable, with why, when the
 * server would refuse it: a removed ref, a changed ref the caller cannot read, or a role
 * below admin. A confirmation that waits for a check says so after 2 s, and one a check
 * holds is sent once more, unless Cancel, Escape or closing the panel ends the wait first. A
 * refusal for a change the person did not read lists the changes, takes the focus and reads
 * the list again, so the panel shows the new change. A server that does not serve the op yet
 * is said so.
 */
export function StaleTermPanel({
  id,
  scope,
  entry,
  roleReason,
  onConfirmed,
  onChanged,
}: {
  /** The panel's id, which its disclosure button controls. */
  id: string;
  scope: { org: string; namespace: string };
  entry: OntologyEntry;
  /** The role a confirmation needs, when the caller lacks it; null for an admin. */
  roleReason: string | null;
  /** The server answered the confirmation, `confirmed: false` when nothing was flagged any
   *  more: the row says so in place of this panel. */
  onConfirmed: (entry: OntologyEntry, answer: ConfirmAnswer) => void;
  /** A ref changed at a commit the panel did not show: the list is read again. */
  onChanged: () => void;
}) {
  const uid = useId();
  const mounted = useMounted();
  const name = entry.name;
  const refs = entry.refs ?? [];
  const stale = refs.filter((r) => STALE_STATES.has(r.state));
  const missing = stale.find((r) => r.state === "missing");
  const confirmation = lastConfirmation(refs);
  // Every commit shown is one the person read; the repositories a check may hold.
  const seen = [...new Set(stale.map((r) => r.commit).filter(Boolean))];
  const repos = [...new Set(stale.map((r) => refParts(r.ref).repo))].join(", ");
  const hiddenWords = t("ui.structure.stale_hidden");
  const reason =
    roleReason ??
    (missing
      ? t("ui.structure.stale_missing", { n: String(entry.code_refs_declared.indexOf(missing.declared) + 1) })
      : entry.stale_hidden
        ? hiddenWords
        : null);

  const [open, setOpen] = useState(false);
  const [note, setNote] = useState("");
  // Idle, a request in flight, or the wait before the one retry a busy answer gets.
  const [phase, setPhase] = useState<"idle" | "sending" | "retrying">("idle");
  const busy = phase !== "idle";
  // Ends the wait before the retry, so backing out sends nothing more. A request in flight
  // is never called back: the server may have applied it.
  const stopRetry = useRef<AbortController | null>(null);
  useEffect(() => () => stopRetry.current?.abort(), []);
  const [status, setStatus] = useState("");
  const [failed, setFailed] = useState<{ text: string; unseen: { ref: string; commit: string }[] } | null>(null);
  const ids = { still: `${uid}still`, note: `${uid}note`, count: `${uid}count`, failed: `${uid}failed` };
  // The control a change of the form hands the focus to, once it is drawn.
  const focusNext = useRef<string | null>(null);
  useEffect(() => {
    if (focusNext.current) document.getElementById(focusNext.current)?.focus();
    focusNext.current = null;
  });
  // Armed at each send, the retry's too, and off during the wait, whose line it would cover.
  useEffect(() => {
    if (phase !== "sending") return;
    const wait = window.setTimeout(
      () => setStatus(t("ui.structure.confirm_waiting", { repo: repos })),
      WAITING_AFTER_MS,
    );
    return () => window.clearTimeout(wait);
  }, [phase, repos]);

  const openForm = () => {
    focusNext.current = ids.note;
    setOpen(true);
  };
  const closeForm = () => {
    stopRetry.current?.abort();
    focusNext.current = ids.still;
    setOpen(false);
  };
  const onKey = (e: KeyboardEvent) => {
    if (e.key !== "Escape" || phase === "sending") return;
    e.preventDefault();
    closeForm();
  };
  // The repository a check holds: as the server names it, else the ones this panel shows.
  const busyRepo = (e: ApiError) =>
    (typeof e.detail.repo === "string" && e.detail.repo) || repos || t("ui.structure.confirm_busy_repo");
  const confirm = async () => {
    setPhase("sending");
    setFailed(null);
    setStatus("");
    const stop = new AbortController();
    stopRetry.current = stop;
    try {
      const answer = await confirmOntology(scope, entry, seen, note, {
        signal: stop.signal,
        onBusy: (e) => {
          if (!mounted.current) return;
          setPhase("retrying");
          setStatus(t("ui.structure.confirm_busy_retry", { repo: busyRepo(e), s: String(busyWaitS(e)) }));
        },
        onRetry: () => {
          if (!mounted.current) return;
          setPhase("sending");
          setStatus("");
        },
      });
      if (mounted.current) onConfirmed(entry, answer);
    } catch (e) {
      if (!mounted.current || stop.signal.aborted) return;
      focusNext.current = ids.failed;
      if (e instanceof ApiError && e.detail.reason === "ontology_changed_since_seen") {
        setFailed({ text: e.serverMessage, unseen: unseenOf(e) });
        onChanged();
      } else if (isRepositoryBusy(e))
        setFailed({ text: t("ui.structure.confirm_busy", { repo: busyRepo(e) }), unseen: [] });
      // The op has no 404 of its own: a replica a release behind, during an upgrade.
      else if (isOpAbsent(e)) setFailed({ text: t("ui.structure.confirm_unsupported"), unseen: [] });
      else setFailed({ text: humanizeError(e), unseen: [] });
    } finally {
      if (mounted.current) {
        setPhase("idle");
        setStatus("");
      }
    }
  };

  return (
    <div id={id} className="mt-2 space-y-3 rounded-sm border border-border p-3">
      {entry.stale_hidden && <p className="m-0 text-xs">{hiddenWords}</p>}
      {confirmation && <p className="m-0 text-xs text-text-muted">{confirmedLine(confirmation)}</p>}
      {stale.length > 0 && (
        <ul aria-label={t("ui.structure.stale_refs")} className="m-0 list-none space-y-3 p-0">
          {stale.map((r) => (
            <StaleRef key={r.declared} r={r} />
          ))}
        </ul>
      )}
      <Unavailable reason={reason}>
        <Button
          type="secondary"
          htmlType="button"
          id={ids.still}
          data-still={`${entry.kind}/${name}`}
          aria-label={t("ui.structure.still_accurate_named", { name })}
          onClick={openForm}
        >
          {t("ui.callout.still_accurate")}
        </Button>
      </Unavailable>
      {open && !reason && (
        // biome-ignore lint/a11y/noStaticElementInteractions: Escape anywhere in the form closes it, as a dialog's does; its controls are its own
        // biome-ignore lint/a11y/noNoninteractiveElementInteractions: as above
        <div className="space-y-2" onKeyDown={onKey}>
          <div>
            <TextAreaField
              id={ids.note}
              label={t("ui.structure.confirm_note")}
              value={note}
              onChange={setNote}
              rows={2}
              maxLength={NOTE_MAX}
              aria-describedby={ids.count}
            />
            <NoteCount id={ids.count} length={note.length} />
          </div>
          <p role="status" className="m-0 text-xs text-text-muted">
            {status}
          </p>
          {failed && (
            <div id={ids.failed} tabIndex={-1} className="space-y-1 text-xs text-danger">
              <p className="m-0">{failed.text}</p>
              {failed.unseen.length > 0 && (
                <ul className="m-0 list-none space-y-0.5 p-0">
                  {failed.unseen.map((u) => (
                    <li key={`${u.ref}@${u.commit}`} className="break-all">
                      {t("ui.structure.unseen", { ref: u.ref, commit: shortCommit(u.commit) })}
                    </li>
                  ))}
                </ul>
              )}
            </div>
          )}
          <div className="flex justify-end gap-2">
            <Button type="secondary" htmlType="button" disabled={phase === "sending"} onClick={closeForm}>
              Cancel
            </Button>
            <BusyButton type="primary" htmlType="button" busy={busy} onClick={() => void confirm()}>
              {t("ui.structure.confirm_named", { name })}
            </BusyButton>
          </div>
        </div>
      )}
    </div>
  );
}

/** One stale ref: its state and change, its old and new place, its signature before and now
 *  when its text differs, its members or columns before and now for a change of them, and
 *  the commit of the change. The change kind picks the members diff, not the signature
 *  text: the kind compares heads blind to the name, so a renamed class whose members
 *  changed is a members change whose heads differ by the name alone. */
function StaleRef({ r }: { r: OntologyRef }) {
  const signature = r.signature_before !== r.signature_now;
  const members =
    (r.change === "members" || r.change === "columns") && (r.members_before.length > 0 || r.members_now.length > 0);
  const sha = shortCommit(r.commit);
  return (
    <li className="space-y-1.5">
      <p className="m-0 break-all text-xs">
        <span className="font-medium">{refStateLine(r)}</span> <span className="font-mono">{r.ref}</span>
        {r.now && (
          <>
            <span aria-hidden="true"> → </span>
            <span className="sr-only">{t("ui.structure.ref_now")}</span>
            <span className="font-mono">{r.now}</span>
          </>
        )}
      </p>
      {signature && (
        <DiffView
          prev={r.signature_before}
          next={r.signature_now}
          prevLabel={t("ui.structure.diff_before")}
          nextLabel={t("ui.structure.diff_now")}
        />
      )}
      {members && (
        <DiffView
          prev={r.members_before.join("\n")}
          next={r.members_now.join("\n")}
          prevLabel={t("ui.structure.diff_before")}
          nextLabel={t("ui.structure.diff_now")}
        />
      )}
      {r.commit && (
        <div className="flex flex-wrap items-center gap-2 text-xs">
          <span className="font-mono">{t("ui.callout.commit", { c: sha })}</span>
          <CopyButton text={r.commit} label={t("ui.structure.copy_commit", { c: sha })} className="shrink-0" />
        </div>
      )}
    </li>
  );
}
