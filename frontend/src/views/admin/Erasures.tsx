import { useEffect, useRef, useState } from "react";
import { Badge, type BadgeState } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { Link } from "@clickhouse/click-ui/Link";
import { Table } from "@clickhouse/click-ui/Table";
import { TextField } from "@clickhouse/click-ui/TextField";
import {
  LONG_CALL_MS,
  exportErasureScope,
  getErasureStatus,
  listErasures,
  requestErasure,
  type CopyReached,
  type ErasureExport,
  type ErasureListRow,
  type ErasureScope,
  type ErasureStatus,
  type MemoriesWrittenLeft,
  type SourceWithoutReader,
  type WaitingOnHold,
} from "../../api";
import { useIdentity, useStore, type SpeakerErasureStart } from "../../lib/state";
import { collectionTitleOf, useSharedCollections } from "../../lib/collectionPlaces";
import { kindLabel } from "../../lib/knowledgeSources";
import { hasAdminClaim, hasOrgAdminClaim } from "../../lib/role";
import { hasWriterClaim } from "../../lib/namespaceUpdate";
import { NO_NAMESPACE_PICKED, needsRole, useNamespaceRoleRead } from "../../lib/namespaceRole";
import { ACCESS_LOADING, roleGap, rolesUnseen } from "../../lib/callReason";
import { useAbortableEffect } from "../../lib/hooks";
import { ApiError } from "../../lib/errors";
import { listTime, listTimeTitle } from "../../lib/format";
import { humanizeError } from "../../lib/errorWords";
import { NameBadge } from "../../components/AgentBadge";
import { ListState } from "../../components/ui/ListState";
import { ListTime } from "../../components/ui/ListTime";
import { Modal, ModalFooter } from "../../components/ui/Modal";
import { TableSkeleton } from "../../components/Skeleton";
import { confirmAction } from "../../components/ConfirmDialog";
import { toast } from "../../components/Toast";
import {
  Alert,
  ChoiceGroup,
  Loading,
  MetaList,
  MetaRow,
  SectionHeading,
  Summary,
  TipTarget,
  Unavailable,
  fieldError,
} from "../../components/ui";
import { saveJson } from "../../lib/download";
import { isRecord } from "../../lib/guards";
import { holdBadge, leftBehindLabel, waitsOn } from "../../lib/erasureHolds";
import { holdLink } from "../../lib/legalHolds";
import { FindByEmail } from "./FindByEmail";
import { SpeakerErasure, type SpeakerStart } from "./SpeakerErasure";
import { SpeakerSuppressions, WORDS_KEPT_OUT_ID } from "./SpeakerSuppressions";
import { useOpReason } from "../../lib/useOpReason";
import { speakerCountsText, speakerScopeNamespaces, speakerScopeText } from "../../api/speakerErasure";
import { actorText } from "./auditGroups";

const ERASURE_STATE: Record<string, BadgeState> = { completed: "success", failed: "danger" };

type ScopeKind = ErasureScope["scope_type"];
/** A scope the Erase dialog offers: one the saga erases, or the preview of one person's
 *  words and items across sources, which opens its page. */
type Choice = ScopeKind | "speaker";

/** The speaker page's start that a removal request's Start a speaker preview left for this
 *  namespace; null for none, or for one left for another namespace. */
function fromRequest(start: SpeakerErasureStart | null, namespace: string): SpeakerStart | null {
  if (!start || start.namespace !== namespace) return null;
  return {
    namespaces: [start.namespace],
    email: start.emails.join(", "),
    requester: start.requester,
    reportId: start.reportId,
  };
}

/**
 * The erasure sagas of the org, and the controls to start one or export a scope's data.
 * erasure.list scopes the rows by caller (an org admin sees every one; anyone else the
 * namespace-scoped erasures of the namespaces they reach). Each scope is offered by the
 * rule its handler applies: erasing a namespace needs admin there (a grant counts) and a
 * flat claim of writer or above (the op is authorized for the org before the handler
 * reads the grant), exporting one an admin claim (the op is authorized for the org, where
 * only a claim reaches), and either for one user across the org an org admin claim. The
 * preview of one person's words takes what erasing the namespace takes, or an org admin
 * claim, and opens its page in place of the table.
 */
export function ErasuresPanel() {
  const identity = useIdentity();
  const whoami = useStore((s) => s.whoami);
  const roleRead = useNamespaceRoleRead(identity.namespace);
  const { role } = roleRead;
  const [rows, setRows] = useState<ErasureListRow[] | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [reload, setReload] = useState(0);
  const [dialog, setDialog] = useState<"request" | "export" | null>(null);
  const [details, setDetails] = useState<string | null>(null);
  // The speaker page in place of the table, with what it starts with: a removal request's
  // Start a speaker preview opens it at once, taken from the store once.
  const [speaker, setSpeaker] = useState<SpeakerStart | null>(() =>
    fromRequest(useStore.getState().speakerErasureStart, identity.namespace),
  );
  useEffect(() => {
    if (useStore.getState().speakerErasureStart) useStore.getState().setSpeakerErasureStart(null);
  }, []);
  // The user id an org admin's Erase opens with, offered after a speaker erasure: the
  // dialog then offers that one scope.
  const [userPrefill, setUserPrefill] = useState<string | null>(null);
  // The email whose speaker erasures the table lists; '' lists every erasure.
  const [personEmail, setPersonEmail] = useState("");
  // Namespace admins see the words speaker erasures keep out, under the table.
  const keptOutShown = useOpReason("erasure.suppressions_list", identity.namespace) === null && !!identity.namespace;

  const orgWide: ScopeKind[] = hasOrgAdminClaim(whoami) ? ["user_id"] : [];
  // With no namespace picked there is no namespace to name: only the org-wide scope is left.
  const here: ScopeKind[] = identity.namespace ? ["namespace"] : [];
  const eraseHere: ScopeKind[] = role === "admin" && hasWriterClaim(whoami) ? here : [];
  const eraseScopes: ScopeKind[] = [...eraseHere, ...orgWide];
  const eraseChoices: Choice[] = [...eraseScopes, ...(eraseHere.length || orgWide.length ? ["speaker" as const] : [])];
  // A namespace export needs an admin claim and admin here, which a flat admin claim always
  // is; the gate caps a delegated token's claim at its creator's grant (`roleOnNamespace`).
  const exportScopes: ScopeKind[] = [...(hasAdminClaim(whoami) && role === "admin" ? here : []), ...orgWide];
  // Both stay in view for whoever reaches no scope, with what the token or the role lacks:
  // export gates on an admin claim and admin here, erasure on admin here and a writer claim.
  // Before whoami is read neither is known.
  const exportReason =
    exportScopes.length > 0
      ? null
      : !whoami
        ? ACCESS_LOADING
        : !hasAdminClaim(whoami)
          ? "Exporting data needs a token with an admin claim."
          : !identity.namespace
            ? NO_NAMESPACE_PICKED
            : (roleGap(roleRead, whoami, identity.namespace) ?? needsRole("admin", identity.namespace, whoami, role));
  // erasure.request names no namespace to the transport, which refuses a token scoped per
  // namespace outright (`_check_scoped_without_target`): its line is the flat claim's, never
  // the server-decides one roleGap gives such a token.
  const eraseNeeds = (): string | null => {
    const ns = identity.namespace;
    const writerClaim = "Erasing data needs a token with a writer claim or above.";
    if (eraseScopes.length > 0) return null;
    if (!whoami) return ACCESS_LOADING;
    if (rolesUnseen(whoami)) return writerClaim;
    // Picking a namespace helps only a token that may erase: admin there is what is left.
    if (!ns) return hasWriterClaim(whoami) ? NO_NAMESPACE_PICKED : writerClaim;
    const gap = roleGap(roleRead, whoami, ns);
    if (gap) return gap;
    if (role === "admin") return writerClaim;
    if (hasWriterClaim(whoami)) return needsRole("admin", ns, whoami, role);
    return `Erasing data needs admin on ${ns} and a token with a writer claim or above.`;
  };
  const eraseReason = eraseNeeds();
  // A reason that appears while its dialog is idle closes it (and its open confirm), so nothing
  // is sent below the gate. A dialog whose request runs stays: its answer or refusal lands
  // there, and no second request can start over it.
  const running = useRef(false);
  useEffect(() => {
    if (running.current) return;
    if ((dialog === "request" && eraseReason) || (dialog === "export" && exportReason)) setDialog(null);
  }, [dialog, eraseReason, exportReason]);

  useAbortableEffect(
    (signal, live) => {
      setError(null);
      setRows(null);
      listErasures({ org: identity.org }, { limit: 100, personEmail, signal })
        .then((r) => {
          if (live()) setRows(r.rows || []);
        })
        .catch((e) => {
          if (live()) setError(e);
        });
    },
    [identity.org, reload, personEmail],
  );

  const actions = (
    <div className="mb-4 flex flex-wrap justify-end gap-2">
      <Unavailable reason={exportReason}>
        <Button type="secondary" htmlType="button" onClick={() => setDialog("export")}>
          Export data
        </Button>
      </Unavailable>
      <Unavailable reason={eraseReason}>
        <Button type="danger" htmlType="button" onClick={() => setDialog("request")}>
          Erase data
        </Button>
      </Unavailable>
    </div>
  );

  // The Details link to the panel: the dialog closes, then the panel's heading takes the focus.
  const showWordsKeptOut = () => {
    setDetails(null);
    window.setTimeout(() => {
      const heading = document.getElementById(WORDS_KEPT_OUT_ID);
      heading?.scrollIntoView?.({ block: "start" });
      heading?.focus();
    }, 0);
  };

  const openSpeaker = eraseChoices.includes("speaker")
    ? (start: SpeakerStart) => {
        setDetails(null);
        setSpeaker(start);
      }
    : undefined;

  if (speaker)
    return (
      <SpeakerErasure
        start={speaker}
        onAlsoUser={
          orgWide.length
            ? (userId) => {
                setUserPrefill(userId);
                setDialog("request");
              }
            : undefined
        }
        onBack={(started) => {
          setSpeaker(null);
          if (started) setReload((n) => n + 1);
        }}
      />
    );

  let body: React.ReactNode;
  if (error) {
    body = <ListState kind="error" things="erasures" error={error} onRetry={() => setReload((n) => n + 1)} />;
  } else if (rows !== null && rows.length === 0 && personEmail) {
    body = (
      <ListState
        kind="empty"
        icon="trash"
        title="No speaker erasure of this email"
        description="No erasure you can read names this person's email."
      />
    );
  } else if (rows !== null && rows.length === 0) {
    body = (
      <ListState
        kind="empty"
        icon="trash"
        title="No erasures yet"
        description="An erasure removes everything Loom holds for one namespace or one user, across every table and external backend, and lands here with its status. Single memories deleted by hand are under Memories → Recently deleted."
      />
    );
  } else {
    body = <ErasuresTable rows={rows} onDetails={setDetails} />;
  }

  return (
    <>
      {actions}
      {eraseChoices.includes("speaker") && (
        <FindByEmail value={personEmail} onFind={setPersonEmail} clearLabel="Show every erasure" />
      )}
      {body}
      <SpeakerSuppressions onErasure={setDetails} />
      {dialog && (
        <ScopeDialog
          mode={dialog}
          scopes={dialog === "export" ? exportScopes : userPrefill !== null ? ["user_id"] : eraseChoices}
          userId={userPrefill ?? ""}
          onSpeaker={() => {
            setDialog(null);
            setSpeaker({});
          }}
          onRunning={(r) => {
            running.current = r;
          }}
          onClose={(changed) => {
            setDialog(null);
            setUserPrefill(null);
            if (changed) setReload((n) => n + 1);
          }}
        />
      )}
      {details && (
        <ErasureDetails
          erasureId={details}
          onSpeaker={openSpeaker}
          wordsKeptOut={keptOutShown ? { namespace: identity.namespace, show: showWordsKeptOut } : undefined}
          onClose={() => setDetails(null)}
        />
      )}
    </>
  );
}

/** The JSON object a scope value holds, or null. */
function scopeObject(scopeValue: string): Record<string, unknown> | null {
  try {
    const parsed: unknown = JSON.parse(scopeValue);
    return isRecord(parsed) ? parsed : Array.isArray(parsed) ? { namespaces: parsed } : null;
  } catch {
    return null;
  }
}

/** A `namespace_list` scope's names and whether it erases from external systems too: a JSON
 *  array of names, or `{"namespaces": [...], "external": bool}`, external unless false. */
function namespaceList(scopeValue: string): { names: string[]; external: boolean } {
  const scope = scopeObject(scopeValue);
  const names = Array.isArray(scope?.namespaces) ? scope.namespaces : [];
  return { names: names.filter((n): n is string => typeof n === "string"), external: scope?.external !== false };
}

/** An erasure's scope in words: "namespace team-x", "user id dana", "3 namespaces: a, b, c",
 *  "session s-1 in team-x". A list names its first three namespaces unless `all`. */
function scopeWords(scopeType: string, scopeValue: string, all = false): string {
  if (scopeType === "speaker") return `a speaker, ${speakerScopeText(scopeValue)}`;
  if (scopeType === "user_id") return `user id ${scopeValue}`;
  if (scopeType === "namespace") return `namespace ${scopeValue}`;
  if (scopeType === "namespace_list") {
    const { names } = namespaceList(scopeValue);
    const shown = all ? names : names.slice(0, 3);
    const more = names.length - shown.length;
    return `${names.length === 1 ? "1 namespace" : `${names.length} namespaces`}: ${shown.join(", ")}${more ? ` and ${more} more` : ""}`;
  }
  const session = scopeType === "session" ? scopeObject(scopeValue) : null;
  if (typeof session?.session_id === "string" && typeof session.namespace === "string")
    return `session ${session.session_id} in ${session.namespace}`;
  return `${scopeType} ${scopeValue}`;
}

/** A scope as the table and the details name it: a speaker scope by how many identifiers
 *  name the person (the record holds only their hashes), any other in words (`scopeWords`). */
function ScopeCell({ scopeType, scopeValue, all = false }: { scopeType: string; scopeValue: string; all?: boolean }) {
  if (scopeType === "speaker") return <span className="text-sm">Speaker · {speakerScopeText(scopeValue)}</span>;
  const words = scopeWords(scopeType, scopeValue, all);
  return (
    <span className="flex flex-col text-sm wrap-anywhere">
      <span>{words.charAt(0).toUpperCase() + words.slice(1)}</span>
      {scopeType === "namespace_list" && (
        <span className="text-xs text-text-muted">
          {namespaceList(scopeValue).external ? "External systems erased too" : "External systems left out"}
        </span>
      )}
    </span>
  );
}

function ErasuresTable({ rows, onDetails }: { rows: ErasureListRow[] | null; onDetails: (id: string) => void }) {
  return (
    <Table
      aria-label="Erasures"
      aria-busy={rows === null || undefined}
      noDataMessage={rows === null ? <TableSkeleton label="Loading erasures" /> : undefined}
      size="sm"
      headers={[
        { label: "Scope" },
        { label: "Reference" },
        { label: "Requester" },
        { label: "Status" },
        { label: "Steps", width: "80px" },
        { label: "Requested", width: "120px" },
        { label: "Completed", width: "120px" },
        { label: <span className="sr-only">Actions</span>, width: "96px" },
      ]}
      rows={(rows ?? []).map((r) => ({
        id: r.erasure_id,
        items: [
          {
            label: (
              <span className="flex flex-col">
                <ScopeCell scopeType={r.scope_type} scopeValue={r.scope_value} />
                {r.scope_type === "speaker" && <span className="text-xs text-text-muted">{speakerCountsText(r)}</span>}
              </span>
            ),
            overflowMode: "wrap",
          },
          { label: r.reference ? <span className="text-sm">{r.reference}</span> : "—" },
          { label: <NameBadge name={actorText(r.requester)} /> },
          {
            label: (
              // The badges wrap in a narrow column, so none is cut off.
              <span className="inline-flex flex-wrap items-center gap-2">
                <Badge text={r.status} state={ERASURE_STATE[r.status] ?? "neutral"} size="sm" />
                <HoldBadge waiting={r.waiting_on_holds} />
                {r.reversals_count > 0 && (
                  <TipTarget
                    tip={`${r.reversals_count} memor${r.reversals_count === 1 ? "y" : "ies"} restored after the erasure — the "completed" status overstates what's actually erased.`}
                  >
                    <Badge text={`${r.reversals_count} reversed`} state="warning" size="sm" />
                  </TipTarget>
                )}
              </span>
            ),
            overflowMode: "wrap",
          },
          { label: <span className="tabular">{r.steps_completed_count}</span> },
          { label: <ListTime time={r.requested_at} quiet /> },
          { label: r.completed_at ? <ListTime time={r.completed_at} quiet /> : "—" },
          {
            label: (
              <Button
                type="empty"
                htmlType="button"
                aria-label={`Details of the erasure of ${scopeWords(r.scope_type, r.scope_value)} requested ${listTime(r.requested_at)}`}
                onClick={() => onDetails(r.erasure_id)}
              >
                Details
              </Button>
            ),
          },
        ],
      }))}
    />
  );
}

// The toast for an erasure still running when the dialog closes: no answer, or the
// saga's run stepped aside for another run of it that is still working.
const STILL_RUNNING = "The erasure may still be running; it shows below as in progress until it ends";

const SCOPE_LABEL: Record<Choice, string> = {
  namespace: "This namespace",
  user_id: "One user id, across the org",
  speaker: "A person's words and items across sources",
};

// What each scope of the Erase dialog does.
const ERASE_WORDS: Record<Choice, string> = {
  namespace:
    "Removes every memory, document, conversation and event Loom holds for the scope, then checks that none is left.",
  user_id:
    "Removes every memory, document and agent conversation filed under this user id, the end user an agent or app named when it wrote them, in every namespace, then checks that none is left. What a person wrote with their own account is filed under another user id and stays: only an erasure of its namespace removes it. Their words in meetings and Slack threads stay too: 'A person's words and items across sources' removes those.",
  speaker:
    "Removes one person's turns and messages from meeting transcripts, Slack threads and issue threads, and the decisions that quote them. The preview also lists the accounts matched, their change-history rows and the mirrors that keep copies; this erasure leaves those. Does not remove their memories, documents or agent conversations: 'One user id, across the org' removes what is filed under their user id, and only an erasure of its namespace removes what they wrote with their own account.",
};

const UNCOUNTED = "Couldn't count the memories this person wrote under their own account";

/** For a user erasure, the memories the person wrote under their own account, which its
 *  scope (the rows filed under the user id) does not reach; null when there are none or
 *  the server does not count them. */
function writtenLeftText(
  who: string,
  left: MemoriesWrittenLeft[] | null | undefined,
  truncated: boolean | undefined,
): string | null {
  if (!left?.length) return null;
  const total = left.reduce((n, m) => n + m.memories, 0);
  const where = left.map((m) => `${m.namespace} ${m.memories.toLocaleString()}`).join(", ");
  const noun = total === 1 ? "memory" : "memories";
  return `${total.toLocaleString()} ${noun} ${who} wrote under their own account, filed under another user id, usually '-' (${where}${truncated ? ", and more namespaces" : ""}); a namespace erasure removes them`;
}

/** The erase and export dialogs: the same scope choice, then either the saga (after a
 *  confirmation) or the export, saved as a JSON file. */
function ScopeDialog({
  mode,
  scopes,
  userId: initialUserId = "",
  onSpeaker,
  onRunning,
  onClose,
}: {
  mode: "request" | "export";
  scopes: Choice[];
  /** The user id the dialog opens with. */
  userId?: string;
  /** The speaker preview was chosen: the panel opens its page. */
  onSpeaker: () => void;
  /** Whether a request is running: the panel's gate keeps a running dialog open. */
  onRunning: (running: boolean) => void;
  onClose: (changed: boolean) => void;
}) {
  const identity = useIdentity();
  const namespace = identity.namespace;
  const requester = useStore((s) => s.whoami?.subject) || "dashboard";
  const [pickedKind, setPickedKind] = useState<Choice>(scopes[0]);
  // The scope a running request was sent for: the dialog shows it until the answer lands,
  // whatever is offered by then. Idle, it shows the scope still offered: a namespace that
  // empties while the dialog is open (Back) leaves the org-wide one.
  const [sent, setSent] = useState<ErasureScope | null>(null);
  const busy = sent !== null;
  const [userId, setUserId] = useState(initialUserId);
  const [error, setError] = useState<string | null>(null);
  // Closed by the gate, the dialog dismisses its open confirm, so nothing is sent below it.
  const gone = useRef<AbortController | null>(null);
  useEffect(() => {
    const leaving = new AbortController();
    gone.current = leaving;
    return () => leaving.abort();
  }, []);

  const user = userId.trim();
  const idleKind = scopes.includes(pickedKind) ? pickedKind : scopes[0];
  const speaker = !sent && idleKind === "speaker";
  const scope: ErasureScope = sent ?? {
    scope_type: idleKind === "speaker" ? "namespace" : idleKind,
    scope_value: idleKind === "namespace" ? namespace : user,
  };
  const kind: Choice = speaker ? "speaker" : scope.scope_type;
  const userError = kind === "user_id" && userId !== "" && ["-", "*"].includes(user) ? "Name one user" : null;
  // A refusal that lands once the gate has a reason leaves the dialog open with no scope offered.
  const ready = !busy && scopes.includes(kind) && scope.scope_value !== "" && !userError;
  const target =
    kind === "namespace" ? `namespace ${scope.scope_value}` : `user id ${scope.scope_value} across the org`;
  const erase = mode === "request";
  const choosing = scopes.length > 1 && scopes.includes(kind);

  const submit = async () => {
    if (speaker) return onSpeaker();
    if (!ready) return;
    if (erase) {
      const ok = await confirmAction({
        title: kind === "namespace" ? `Erase everything for ${target}?` : `Erase everything filed under ${target}?`,
        message:
          kind === "namespace"
            ? "Every row is deleted, in every table and external backend. Nothing can be restored."
            : "Every row filed under this user id is deleted, in every table and external backend. What people wrote under their own accounts stays. Nothing can be restored.",
        confirmLabel: "Erase",
        danger: true,
        signal: gone.current?.signal,
      });
      if (!ok) return;
    }
    setSent(scope);
    onRunning(true);
    setError(null);
    const signal = AbortSignal.timeout(LONG_CALL_MS);
    try {
      if (erase) {
        const r = await requestErasure(identity.org, scope, requester, signal);
        const left = writtenLeftText(scope.scope_value, r.memories_written_left, r.memories_written_left_truncated);
        if (r.status === "in_progress") toast(STILL_RUNNING, "info");
        else if (r.status === "failed") toast(`Erasure failed: ${r.failure_reason}`, "error");
        else if (left) toast(`Erasure ${r.status}. Not erased: ${left}.`, "info");
        else if (kind === "user_id" && r.memories_written_left === null)
          toast(`Erasure ${r.status}. ${UNCOUNTED}: open its details in a moment.`, "info");
        else toast(`Erasure ${r.status}`, "ok");
        onClose(true);
      } else {
        const data = await exportErasureScope(identity.org, scope, requester, SECTION_LIMIT, signal);
        saveJson(data, `loom-export-${scope.scope_value}.json`);
        const cut = truncatedSections(data);
        if (cut.length) toast(`The export stopped at its limit in ${cut.join(", ")}`, "info");
        onClose(false);
      }
    } catch (e) {
      // Only a 4xx is a refusal. Without an answer, or after a 5xx (Loom's own may come
      // after the saga was registered), the saga may still be running, and a second Erase
      // would start another.
      if (erase && !(e instanceof ApiError && e.status < 500)) {
        toast(STILL_RUNNING, "info");
        onClose(true);
        return;
      }
      // The dialog may show another scope once idle: the refusal names the one it was for.
      setError(`Couldn't ${erase ? "erase" : "export"} ${target}: ${humanizeError(e, { bare: true })}`);
      setSent(null);
    } finally {
      onRunning(false);
    }
  };

  return (
    <Modal
      open
      onOpenChange={(v) => !v && !busy && onClose(false)}
      title={erase ? "Erase data" : "Export data"}
      className="w-full max-w-[520px]"
    >
      <form
        onSubmit={(e) => {
          e.preventDefault();
          void submit();
        }}
      >
        <div className="space-y-4">
          <p className="text-sm text-text-muted leading-relaxed">
            {erase
              ? ERASE_WORDS[kind]
              : `Downloads the memories, documents, conversations and events Loom holds for the scope as one JSON file, up to ${SECTION_LIMIT.toLocaleString()} rows a section; conversations also stop at a size limit.`}
          </p>
          {choosing && (
            <ChoiceGroup
              label="Scope"
              value={kind}
              onChange={setPickedKind}
              options={scopes.map((s) => ({ value: s, label: SCOPE_LABEL[s] }))}
              disabled={busy}
            />
          )}
          {/* A single scope is still said (one user's spans the org), and so is a running
              request's scope once the choice no longer offers it. */}
          {(!choosing || kind === "namespace") && (
            <MetaList>
              {!choosing && <MetaRow label="Scope">{SCOPE_LABEL[kind]}</MetaRow>}
              {kind === "namespace" && (
                <MetaRow label="Namespace">
                  <span className="font-mono">{scope.scope_value}</span>
                </MetaRow>
              )}
            </MetaList>
          )}
          {kind === "user_id" && (
            <TextField
              id="erasure-user-id"
              label="User id"
              value={userId}
              onChange={setUserId}
              disabled={busy}
              {...fieldError("erasure-user-id-error", userError)}
            />
          )}
          {error && <Alert role="alert" state="danger" text={error} />}
        </div>
        <ModalFooter>
          <Button type="secondary" htmlType="button" disabled={busy} onClick={() => onClose(false)}>
            Cancel
          </Button>
          {speaker ? (
            <Button type="primary" htmlType="submit">
              Continue
            </Button>
          ) : (
            <Button type={erase ? "danger" : "primary"} htmlType="submit" disabled={!ready} loading={busy}>
              {erase ? "Erase" : "Download"}
            </Button>
          )}
        </ModalFooter>
      </form>
    </Modal>
  );
}

// erasure.export's default `section_limit`.
const SECTION_LIMIT = 10_000;

const SECTIONS = ["memory", "knowledge", "conversations", "conversation_threads", "agent_events", "audit_log"] as const;

/** The sections the export cut at their limit. */
function truncatedSections(data: ErasureExport): string[] {
  return SECTIONS.filter((s) => data[s].truncated).map((s) => s.replaceAll("_", " "));
}

/** One saga's state from erasure.status: where it stands and what the final census found.
 *  `onSpeaker`, given to whoever may preview a person's words, opens that page from a
 *  speaker erasure's name-only matches and from a completed user erasure;
 *  `wordsKeptOut`, given to whoever sees the Words kept out panel, goes to that panel
 *  from a speaker erasure whose scope holds the panel's namespace. */
function ErasureDetails({
  erasureId,
  onSpeaker,
  wordsKeptOut,
  onClose,
}: {
  erasureId: string;
  onSpeaker?: (start: SpeakerStart) => void;
  wordsKeptOut?: { namespace: string; show: () => void };
  onClose: () => void;
}) {
  const [status, setStatus] = useState<ErasureStatus | null>(null);
  const [error, setError] = useState<unknown>(null);
  useAbortableEffect(
    (signal, live) => {
      getErasureStatus(erasureId, { signal })
        .then((s) => live() && setStatus(s))
        .catch((e) => live() && setError(e));
    },
    [erasureId],
  );
  // Stores with what they left, by label; a receipt written without them, by census key.
  const residue: [string, number][] = status?.copies_reached
    ? status.copies_reached.filter((c) => (c.residue ?? 0) > 0).map((c) => [c.label || c.store, c.residue ?? 0])
    : Object.entries(status?.residue ?? {}).filter(([, n]) => n > 0);
  return (
    <Modal open onOpenChange={(v) => !v && onClose()} title="Erasure details" className="w-full max-w-[560px]">
      {!!error && <Alert role="alert" state="danger" text={humanizeError(error, { read: true })} />}
      {!error && status === null && <Loading label="Loading erasure" />}
      {status && !status.found && <Alert state="warning" text="This erasure is no longer recorded." />}
      {status?.found && (
        <MetaList>
          <MetaRow label="Scope">
            <ScopeCell scopeType={status.scope_type ?? ""} scopeValue={status.scope_value ?? ""} all />
          </MetaRow>
          {status.reference && <MetaRow label="Reference">{status.reference}</MetaRow>}
          <MetaRow label="Status">
            <span className="inline-flex items-center gap-2">
              <Badge
                text={status.status ?? "unknown"}
                state={ERASURE_STATE[status.status ?? ""] ?? "neutral"}
                size="sm"
              />
              <HoldBadge waiting={status.waiting_on_holds} />
            </span>
          </MetaRow>
          <MetaRow label="Requester">{status.requester && <NameBadge name={actorText(status.requester)} />}</MetaRow>
          {status.requested_at && (
            <MetaRow label="Requested">
              <ListTime time={status.requested_at} />
            </MetaRow>
          )}
          {status.completed_at && (
            <MetaRow label="Completed">
              <ListTime time={status.completed_at} />
            </MetaRow>
          )}
          {status.verified_at && (
            <MetaRow label="Verified">
              <ListTime time={status.verified_at} />
            </MetaRow>
          )}
          {status.failure_reason && <MetaRow label="Failure">{status.failure_reason}</MetaRow>}
          {status.scope_type === "speaker" && <SpeakerCounts status={status} onSpeaker={onSpeaker} />}
          {status.scope_type === "speaker" &&
            wordsKeptOut &&
            speakerScopeNamespaces(status.scope_value ?? "").includes(wordsKeptOut.namespace) && (
              <MetaRow label="Later syncs">
                <Link component="button" type="button" size="sm" onClick={wordsKeptOut.show}>
                  Words kept out
                </Link>
              </MetaRow>
            )}
          <MetaRow label={leftBehindLabel(status.holds_partial)}>
            {!status.verified_at ? (
              status.status === "in_progress" ? (
                "Not checked yet"
              ) : (
                "Counts unavailable"
              )
            ) : residue.length === 0 ? (
              <HeldLeft
                // A user erasure's census covers only what is filed under the user id.
                nothing={status.scope_type === "user_id" ? "Nothing filed under this user id" : "Nothing"}
                waiting={status.waiting_on_holds ?? []}
                onClose={onClose}
              />
            ) : (
              residue.map(([store, n]) => (
                <div key={store} className={status.copies_reached ? "text-xs" : "font-mono text-xs"}>
                  {store}: {n}
                </div>
              ))
            )}
          </MetaRow>
          {status.copies_reached && status.copies_reached.length > 0 && (
            <MetaRow label="Stores reached">
              <StoresReached copies={status.copies_reached} />
            </MetaRow>
          )}
          <WrittenLeft status={status} />
        </MetaList>
      )}
      {status?.found && <UnreadSources status={status} />}
      <ModalFooter>
        {status?.found && status.scope_type === "user_id" && status.status === "completed" && onSpeaker && (
          <Button type="secondary" htmlType="button" onClick={() => onSpeaker(userSpeakerStart(status.scope_value))}>
            Also erase their words and items across sources…
          </Button>
        )}
        <Button type="secondary" htmlType="button" onClick={onClose}>
          Close
        </Button>
      </ModalFooter>
    </Modal>
  );
}

/** A store's note in words: why it is counted as it is. */
function reachNote(copy: CopyReached): string {
  const note = copy.note ?? "";
  if (note.startsWith("noncurrent_days:")) {
    const days = Number(note.slice("noncurrent_days:".length));
    return `expire after ${days} day${days === 1 ? "" : "s"}`;
  }
  return REACH_NOTES[note] ?? "";
}

const REACH_NOTES: Record<string, string> = {
  no_noncurrent_expiry: "no noncurrent expiry",
  not_versioned: "not versioned: a delete is final",
  lifecycle_unreadable: "bucket rules unreadable",
  keys_not_listed: "keys not listed",
  ttl: "expire by time",
  codes_only: "mirrors: codes only",
};

/** One line per store an erasure reached, by label: what it left, when a copy that
 *  expires by itself is gone, and why it is counted as it is. The stores that hold
 *  nothing and say nothing more are folded under a count. */
function StoresReached({ copies }: { copies: CopyReached[] }) {
  const line = (c: CopyReached) =>
    [
      `${c.label || c.store}: ${c.residue ?? "not counted"}`,
      c.gone_by ? `gone by ${listTimeTitle(c.gone_by)}` : "",
      reachNote(c),
    ]
      .filter(Boolean)
      .join(" · ");
  const plain = (c: CopyReached) => c.residue === 0 && !c.gone_by && !c.note;
  const shown = copies.filter((c) => !plain(c));
  const folded = copies.filter(plain);
  return (
    <div className="space-y-1 text-xs">
      {shown.map((c) => (
        <div key={c.store}>{line(c)}</div>
      ))}
      {folded.length > 0 && (
        <details>
          <Summary>
            {folded.length.toLocaleString()} more {folded.length === 1 ? "store" : "stores"} with nothing left
          </Summary>
          {folded.map((c) => (
            <div key={c.store}>{line(c)}</div>
          ))}
        </details>
      )}
    </div>
  );
}

/** A user erasure's "Not erased" row: the memories the person wrote under their own
 *  account. Nothing for another scope, none, or a server a release behind. */
function WrittenLeft({ status }: { status: ErasureStatus }) {
  const left = status.memories_written_left;
  if (status.scope_type !== "user_id" || left === undefined || left?.length === 0) return null;
  const text = writtenLeftText(status.scope_value ?? "", left, status.memories_written_left_truncated);
  return <MetaRow label="Not erased">{text ?? `${UNCOUNTED}. Open the details again in a moment.`}</MetaRow>;
}

/** The speaker page a user erasure opens: its email filled in when the user id is one. */
function userSpeakerStart(userId: string | null | undefined): SpeakerStart {
  return userId?.includes("@") ? { email: userId } : {};
}

/** What a speaker erasure did, from its record's counts. Preview again reopens the page
 *  with the erasure's namespaces; the identifiers are typed again, since the record holds
 *  only their hashes. Anyone but an org admin previews the namespace they are on, so they
 *  are told to switch to the erasure's namespace first. */
function SpeakerCounts({ status, onSpeaker }: { status: ErasureStatus; onSpeaker?: (start: SpeakerStart) => void }) {
  const identity = useIdentity();
  const orgAdmin = hasOrgAdminClaim(useStore((s) => s.whoami));
  const namespaces = speakerScopeNamespaces(status.scope_value ?? "");
  const elsewhere = !orgAdmin && !(namespaces.length === 1 && namespaces[0] === identity.namespace);
  const n = (v: number | null | undefined) => v ?? 0;
  const counts = [
    `${n(status.documents_rewritten).toLocaleString()} documents rewritten`,
    `${n(status.turns_removed).toLocaleString()} turns removed`,
    `${n(status.titles_rewritten).toLocaleString()} titles rewritten`,
    `${n(status.decisions_purged).toLocaleString()} decisions deleted`,
  ].join(" · ");
  const outside = n(status.decisions_outside_scope);
  return (
    <>
      <MetaRow label="Erased">{counts}</MetaRow>
      <MetaRow label="Titles kept">{n(status.titles_kept).toLocaleString()}</MetaRow>
      {n(status.deleted_documents_purged) > 0 && (
        <MetaRow label="Deleted documents purged">{n(status.deleted_documents_purged).toLocaleString()}</MetaRow>
      )}
      <MetaRow label="Found after the preview">{n(status.found_after_preview).toLocaleString()}</MetaRow>
      {n(status.name_only_not_erased) > 0 && (
        <MetaRow label="Not erased (name only)">
          {n(status.name_only_not_erased).toLocaleString()} ·{" "}
          {!onSpeaker ? (
            "Preview again by name to include them"
          ) : elsewhere ? (
            namespaces.length === 1 ? (
              `Switch to ${namespaces[0]} to preview again`
            ) : (
              "An org admin can preview these namespaces again"
            )
          ) : (
            <Link component="button" type="button" size="sm" onClick={() => onSpeaker({ namespaces })}>
              Preview again
            </Link>
          )}
        </MetaRow>
      )}
      {outside > 0 && (
        <MetaRow label="Out of reach">
          {outside.toLocaleString()} {outside === 1 ? "decision that quotes" : "decisions that quote"} this person{" "}
          {outside === 1 ? "is" : "are"} in namespaces this erasure could not reach; an org admin's erasure deletes{" "}
          {outside === 1 ? "it" : "them"}
        </MetaRow>
      )}
      <SpeakerReceipt status={status} />
    </>
  );
}

// The copies of a person's words a speaker erasure's receipt names as held outside Loom.
const HELD_OUTSIDE: Record<string, string> = {
  owner_raw_copy: "a table source owner's raw copy",
  chat_app_answers: "answers the chat app posted",
  ask_ai_browser_conversations: "Ask AI conversations a browser keeps",
  caller_kept_results: "results callers kept",
};

/** A speaker erasure's receipt past its counts: the listed documents already gone, the
 *  change history stripped, the accounts and mirrors it reached, the copies it cannot
 *  reach, and the fixed words for what it leaves and covers. Each field is absent from a
 *  server a release behind, and then shows nothing. */
function SpeakerReceipt({ status }: { status: ErasureStatus }) {
  const n = (v: number | null | undefined) => v ?? 0;
  const listed = [
    n(status.copies_purged) > 0 ? `${n(status.copies_purged).toLocaleString()} erased from older versions` : "",
    n(status.already_removed) > 0 ? `${n(status.already_removed).toLocaleString()} already removed everywhere` : "",
    n(status.left_out) > 0 ? `${n(status.left_out).toLocaleString()} left out` : "",
  ].filter(Boolean);
  const ids = status.matched_ids ?? [];
  const holders = status.upstream_holders ?? [];
  const outside = status.held_outside ?? [];
  return (
    <>
      {listed.length > 0 && <MetaRow label="Listed documents">{listed.join(" · ")}</MetaRow>}
      {n(status.code_rows_stripped) > 0 && (
        <MetaRow label="Change history">
          {n(status.code_rows_stripped).toLocaleString()} rows without their text, each keeping its number, files and
          merge commit
        </MetaRow>
      )}
      {ids.length > 0 && (
        <MetaRow label="Accounts matched">
          {ids.length.toLocaleString()} ({[...new Set(ids.map((i) => kindLabel(i.kind)))].sort().join(", ")})
        </MetaRow>
      )}
      {(status.mirror_lines ?? []).map((m) => (
        <MetaRow key={m.code} label={`Mirror ${m.code}`}>
          {m.choice === "include" ? "included" : "left"}
          {m.count == null ? "" : ` · ${m.count.toLocaleString()} ${m.count === 1 ? "document" : "documents"}`}
        </MetaRow>
      ))}
      {holders.length > 0 && (
        <MetaRow label="Kept upstream">
          The upstream system keeps its original: {holders.map(kindLabel).join(", ")}
        </MetaRow>
      )}
      {outside.length > 0 && (
        <MetaRow label="Not reached">
          Loom holds no record of these: {outside.map((k) => HELD_OUTSIDE[k] ?? k).join(", ")}
        </MetaRow>
      )}
      {status.unattributed && <MetaRow label="Left in others' units">{status.unattributed}</MetaRow>}
      {status.scope_sentence && <MetaRow label="Covers">{status.scope_sentence}</MetaRow>}
    </>
  );
}

/** The badge of an erasure whose documents wait on legal holds: admins of their
 *  namespaces only, since only they are answered the waits. */
function HoldBadge({ waiting }: { waiting: WaitingOnHold[] | undefined }) {
  const badge = holdBadge(waiting);
  if (!badge) return null;
  return (
    <TipTarget tip={badge.tip}>
      <Badge text={badge.text} state="warning" size="sm" />
    </TipTarget>
  );
}

/** Nothing left behind, less the documents legal holds keep: each hold a link to it. */
function HeldLeft({ nothing, waiting, onClose }: { nothing: string; waiting: WaitingOnHold[]; onClose: () => void }) {
  const navigate = useStore((s) => s.navigate);
  if (waiting.length === 0) return <>{nothing}</>;
  return (
    <>
      {nothing} outside legal holds
      {waiting.map((w) => {
        const holdId = w.hold_id;
        return (
          <span key={`${w.namespace}/${holdId ?? ""}`}>
            {" · "}
            {waitsOn(w)}
            {holdId === null ? null : (
              <>
                {" "}
                <Link
                  component="button"
                  type="button"
                  size="sm"
                  aria-label={`Open legal hold ${holdId} in ${w.namespace}`}
                  onClick={() => {
                    onClose();
                    navigate("admin:legal_holds", holdLink({ hold_id: holdId, namespace: w.namespace }));
                  }}
                >
                  {holdId}
                </Link>
              </>
            )}
          </span>
        );
      })}
    </>
  );
}

/** What a user erasure leaves for a person to decide: the organization's sources in
 *  collections no one can read now. Its present state, no part of the receipt. */
function UnreadSources({ status }: { status: ErasureStatus }) {
  const sources = status.sources_without_reader;
  const truncated = status.sources_without_reader_truncated === true;
  // A server a release behind states no list, and an empty whole one leaves nothing to
  // decide. An empty list that is cut is not "none": the sources past the bound were not read.
  if (status.scope_type !== "user_id" || sources === undefined) return null;
  if (sources?.length === 0 && !truncated) return null;
  return (
    <section aria-labelledby="unread-sources-heading" className="mt-4 space-y-2 text-sm">
      <SectionHeading
        id="unread-sources-heading"
        level={3}
        label="Collections no one can read now, in this organization"
      />
      {sources === null ? (
        <p className="text-text-muted">Could not be read. Open the details again in a moment.</p>
      ) : sources.length === 0 ? (
        <p className="text-text-muted">
          None of the first 1,000 sources is in such a collection. The rest were not examined.
        </p>
      ) : (
        <UnreadSourceList sources={sources} truncated={truncated} />
      )}
    </section>
  );
}

function UnreadSourceList({ sources, truncated }: { sources: SourceWithoutReader[]; truncated: boolean }) {
  const { org } = useIdentity();
  const collections = useSharedCollections(org);
  const mine = useStore((s) => s.myNamespaces);
  const navigate = useStore((s) => s.navigate);
  // Only a collection the viewer reads opens in the Library; any other is its name.
  const readable = new Set((collections ?? []).map((c) => c.namespace));
  return (
    <>
      <ul className="space-y-1">
        {sources.map((s) => (
          <li key={`${s.namespace}/${s.name}`} className="break-words">
            {readable.has(s.namespace) ? (
              <Link
                component="button"
                type="button"
                size="sm"
                onClick={() => navigate("knowledge", { query: { collection: s.namespace } })}
              >
                {collectionTitleOf(s.namespace, collections, mine)}
              </Link>
            ) : (
              <span className="font-mono text-xs">{s.namespace}</span>
            )}
            : {s.name} ({kindLabel(s.kind)})
          </li>
        ))}
      </ul>
      {truncated && <p className="text-text-muted">More sources than are listed here.</p>}
      <p className="text-text-muted">
        Nothing was retired: each source keeps syncing. Erase the collection, or ask a platform administrator to grant a
        reader.
      </p>
    </>
  );
}
