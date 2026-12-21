import type { ReactNode } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import {
  absentHeldLine,
  ASSIGNED_ROWS,
  copiesWithheld,
  DOCUMENTS_IN_LIBRARY,
  evidenceWords,
  kindLabel,
  LAST_FULL_LISTING,
  NO_DOCUMENT_LIMIT,
  optoutLine,
  participantsUnavailableLine,
  rateLimitLine,
  rateWords,
  RECORDING_LINKS_LABEL,
  RETIREMENT_HELD,
  rpsWords,
  SHOW_ITS_DOCUMENTS,
  sourceConfigText,
  sourceItemText,
  syncBadge,
  turnTimesLine,
  type KnowledgeSourceDetail,
} from "../../lib/knowledgeSources";
import { fmtInt } from "../../lib/format";
import { ARCHIVED_ON_LABEL, archivedText } from "../../lib/sourceArchive";
import { NameBadge } from "../../components/AgentBadge";
import { ColumnValue } from "../../components/ColumnValue";
import { ListTime, MetaList, MetaRow, SectionHeading } from "../../components/ui";
import { CardBlock } from "./CardBlock";
import { CutList } from "./CutList";
import { UNVERIFIED, type DetailView } from "./view";

const OWNER_LIVE = "As its owner you also get live results from the provider in your own searches.";

/** A slack source's retention when it is shorter than the backfill window: the window's
 *  reading stops at its cut-off. "" otherwise and from an older server. */
function retentionShortens(detail: KnowledgeSourceDetail): string {
  const floor = detail.read_floor_days;
  return floor != null && floor < (detail.backfill_days ?? 0)
    ? `; retention keeps ${fmtInt(floor)} ${floor === 1 ? "day" : "days"}`
    : "";
}

/**
 * What a source is, for every reader of its place: its card (description, tags, authority
 * grade, clocks and tier), its kind and what it reads, who connected or added it, its last
 * sync, its archive, how to leave one's messages out of a Slack source, and the documents
 * it wrote. Where the place's administrator excludes a listed document, `excludeButton`
 * draws its control on the row; `onEditCard` (the administrator) opens the Edit card
 * dialog.
 */
export function Overview({
  org,
  namespace,
  detail,
  view,
  excludeButton,
  onEditCard,
  onShowDocuments,
}: {
  org: string;
  namespace: string;
  detail: KnowledgeSourceDetail;
  view: DetailView;
  excludeButton?: (uri: string, title: string) => ReactNode;
  onEditCard?: () => void;
  /** Lists an assigned source's documents where the dialog was opened; absent where no
   *  list of them is on the page. */
  onShowDocuments?: () => void;
}) {
  const { worker, assigned, hidden, unavailable, rule } = view;
  const evidence = evidenceWords(detail);
  // The provider answers a connected source's owner live only when the server verified
  // them and the source is served, which is when the provider's permissions decide who
  // reads its copies.
  const ownerLive =
    !hidden && detail.credential_mode === "connected" && detail.owned_by_caller === true && rule.token !== "";
  const copies = [rule.copy, rule.later].filter(Boolean);
  const turnTimes = turnTimesLine(detail.kind, detail.time_precision_counts);
  const okTurn = detail.sync.status === "ok";
  // An assigned source's copies are withheld: its badge says so, as its list row does.
  const withheld = assigned ? copiesWithheld(detail.sync, detail.created_at) : "";
  const limit = hidden ? "" : rateLimitLine(detail.sync);
  // The notice posted in each channel names the reaction: every reader is told it.
  const optout = detail.kind === "slack" ? (detail.optout_reaction ?? "") : "";
  const archived = detail.card?.lifecycle?.status === "archived" ? detail.card.lifecycle : null;
  return (
    <div className="space-y-4">
      <CardBlock org={org} namespace={namespace} name={detail.name} card={detail.card} onEdit={onEditCard} />
      {detail.kind === "recording" && detail.participants === "unavailable" && (
        <p className="text-sm">{participantsUnavailableLine(detail.missing_scope ?? "")}</p>
      )}
      <MetaList>
        <MetaRow label="Kind">{kindLabel(detail.kind)}</MetaRow>
        {archived && (
          <MetaRow label={ARCHIVED_ON_LABEL} tone="warn">
            {archivedText(archived)}
          </MetaRow>
        )}
        {detail.kind === "recording" && detail.recording_links !== undefined && (
          <MetaRow label={RECORDING_LINKS_LABEL}>{detail.recording_links ? "On" : "Off"}</MetaRow>
        )}
        {/* How many of its transcripts place each turn in time; a mirrored source's are
            counted for nobody, so it answers none. */}
        {!!turnTimes && <MetaRow label="Turn times">{turnTimes}</MetaRow>}
        {/* Whether a current listing of the provider's permissions stands behind the
            copies: a connected source's to its owner, and that of a source no person
            owns to the place's administrators. */}
        {evidence && (
          <MetaRow label="Permissions">
            {evidence.badge && (
              <div>
                <Badge text={evidence.badge} state="warning" size="sm" />
              </div>
            )}
            <div>{evidence.text}</div>
          </MetaRow>
        )}
        {/* Left out when the server answers neither fact about the copies. */}
        {copies.length > 0 && (
          <MetaRow label="Copies">
            {copies.map((line) => (
              <div key={line}>{line}</div>
            ))}
            {ownerLive && <div>{OWNER_LIVE}</div>}
          </MetaRow>
        )}
        {/* What it reads: its items; a recording source's config, or an older
            server's, which answers no items. An assigned source: who syncs it, with
            which reader, what it reads and keeps at most, who assigned it, and the
            start of the address of each copy. Its items carry an id and no type. */}
        {assigned ? (
          <>
            <MetaRow label={ASSIGNED_ROWS.worker}>
              <NameBadge name={detail.worker_subject ?? ""} quiet />
            </MetaRow>
            <MetaRow label={ASSIGNED_ROWS.reader}>{detail.reader}</MetaRow>
            <MetaRow label={ASSIGNED_ROWS.reads} mono>
              <CutList
                items={(detail.items ?? []).map((item) => String(item.id ?? ""))}
                keyOf={(id) => id}
                rowClassName="break-all"
              >
                {(id) => id}
              </CutList>
            </MetaRow>
            <MetaRow label={ASSIGNED_ROWS.limit}>
              {detail.max_documents ? fmtInt(detail.max_documents) : NO_DOCUMENT_LIMIT}
            </MetaRow>
            <MetaRow label={ASSIGNED_ROWS.manager}>
              <NameBadge name={detail.managed_by ?? ""} quiet />
            </MetaRow>
            {!!detail.uri_prefix && (
              <MetaRow label={ASSIGNED_ROWS.prefix} mono className="break-all">
                {detail.uri_prefix}
              </MetaRow>
            )}
          </>
        ) : hidden ? (
          <MetaRow label="Reads">{unavailable}</MetaRow>
        ) : detail.kind === "slack" ? (
          // Its channels are in Coverage; the row says what each reads.
          <MetaRow label="Earlier threads">
            {detail.backfill_days
              ? `Threads started up to ${fmtInt(detail.backfill_days)} ${detail.backfill_days === 1 ? "day" : "days"} before each channel was added${retentionShortens(detail)}`
              : "None: only messages posted after each channel was added"}
          </MetaRow>
        ) : detail.items?.length ? (
          <MetaRow label="Reads" mono>
            {detail.items.map((item) => (
              <div key={sourceItemText(item)}>{sourceItemText(item)}</div>
            ))}
          </MetaRow>
        ) : (
          Object.entries(detail.config).map(([k, v]) => (
            <MetaRow key={k} label={k} mono>
              {sourceConfigText(v)}
            </MetaRow>
          ))
        )}
        {!!detail.include?.length && <MetaRow label="File kinds">{detail.include.join(", ")}</MetaRow>}
        {/* The person whose account reads the source, and who alone reconnects it:
            answered to them and to the place's administrators. */}
        {!!detail.owner_subject && (
          <MetaRow label="Connected by">
            <NameBadge name={detail.owner_subject} quiet />
          </MetaRow>
        )}
        {!assigned && <MetaRow label="Added by">{hidden ? unavailable : detail.created_by || "—"}</MetaRow>}
        <MetaRow label="Last sync">
          {hidden && unavailable}
          {!hidden && detail.sync.last_synced_at && (
            <>
              <ListTime time={detail.sync.last_synced_at} />
              {" · "}
            </>
          )}
          {!hidden && syncBadge(detail.sync, detail.credential_mode, detail.max_documents, withheld).text}
          {limit && <div>{limit}</div>}
        </MetaRow>
        {/* The upstream budget, answered to a namespace admin alone. The declared rate
            follows where the words show another figure, and a throttled source's words
            already count its rate-limited calls. */}
        {detail.rate && (
          <MetaRow label="Rate">
            <ColumnValue value={rateWords(detail.rate)} />
            {detail.rate.declared_rps !== null &&
              (detail.rate.learned_rps !== null ||
                detail.rate.state === "paused" ||
                detail.rate.state === "throttled") &&
              ` · declared ${rpsWords(detail.rate.declared_rps)}`}
            {detail.rate.state !== "throttled" &&
              detail.rate.rate_limited_24h > 0 &&
              ` · ${fmtInt(detail.rate.rate_limited_24h)} rate-limited in 24 h`}
          </MetaRow>
        )}
        {/* An assigned source's sync block is answered to every reader of the namespace,
            so the row does not follow `hidden`. */}
        {(detail.sync.absent_held ?? 0) > 0 && (
          <MetaRow label={RETIREMENT_HELD} tone="warn">
            <div>{absentHeldLine(detail.sync)}</div>
            {detail.sync.last_full_at && (
              <div>
                {LAST_FULL_LISTING} <ListTime time={detail.sync.last_full_at} />
              </div>
            )}
          </MetaRow>
        )}
        {/* A failed turn's error, or why an ok turn stopped early. */}
        {detail.sync.error && (
          <MetaRow label={okTurn ? "Note" : "Error"} tone={okTurn ? undefined : "danger"}>
            {detail.sync.error}
          </MetaRow>
        )}
      </MetaList>
      {optout && <p className="text-sm">{optoutLine(optout)}</p>}
      <section>
        <SectionHeading label="Documents" level={4} count={hidden || assigned ? undefined : detail.documents.length} />
        {assigned && onShowDocuments ? (
          // The server lists an assigned source's documents in no answer of its details:
          // the page that opened the dialog lists them.
          <>
            <p className="text-sm text-text-muted">{DOCUMENTS_IN_LIBRARY}</p>
            <Button type="secondary" htmlType="button" className="mt-1" onClick={onShowDocuments}>
              {SHOW_ITS_DOCUMENTS}
            </Button>
          </>
        ) : hidden || assigned ? (
          <p className="text-sm text-text-muted">
            {worker
              ? "A worker source's documents are not shown."
              : detail.owned_by_caller
                ? `${UNVERIFIED}.`
                : "The documents are not available to you."}
          </p>
        ) : detail.documents.length === 0 ? (
          <p className="text-sm text-text-muted">No document yet.</p>
        ) : (
          <ul className="mt-1 max-h-64 overflow-y-auto divide-y divide-border">
            {detail.documents.map((d) => (
              <li key={d.source_uri} className="flex items-center gap-2 py-1.5 text-xs">
                <span className="min-w-0 flex-1 truncate">{d.title || d.source_uri}</span>
                <ListTime time={d.ingested_at} quiet />
                {excludeButton?.(d.source_uri, d.title || d.source_uri)}
              </li>
            ))}
          </ul>
        )}
      </section>
    </div>
  );
}
