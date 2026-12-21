import { Button } from "@clickhouse/click-ui/Button";
import {
  canReadAgain,
  channelLabel,
  channelName,
  channelStatusWords,
  linkCounts,
  okChannelNames,
  slackChannelsOf,
  slackFollowLine,
  type KnowledgeSourceChannel,
  type KnowledgeSourceDetail,
  type SourceCaller,
} from "../../lib/knowledgeSources";
import { fmtInt, listTimeTitle, utcDay } from "../../lib/format";
import { progressText } from "../../lib/sourceColumns";
import { BusyButton } from "../../components/ui/BusyButton";
import { MetaList, MetaRow, SectionHeading } from "../../components/ui";
import { SlackNotice } from "../SlackNotice";
import { coverageControlsShown } from "./sections";
import { WaitingChannels, WaitingCount } from "./WaitingChannels";

/** Under a Slack source's channels: what leaves Loom when Slack deletes it, and up to when
 *  Slack's deletions and edits are reflected. */
export const SLACK_DELETIONS_FOLLOWED = "Messages deleted in Slack are removed from Loom.";
export const SLACK_NOT_YET_REREAD =
  "Loom has not yet reread every channel; the time up to which deletions and edits are reflected shows here once it has.";

/** A channel's copies older than what Slack still returns, which Loom keeps. */
export function keptBeyondLine(n: number): string {
  return `${fmtInt(n)} ${n === 1 ? "copy" : "copies"} kept that Slack no longer returns`;
}

/** The controls of a Slack source's channel list, which the dialog holds. */
export interface ChannelControls {
  /** The channel whose removal is in flight; every other button waits for it. */
  busy: string | null;
  /** An ended session offers no button until sign-in. */
  expired: boolean;
  headingId: string;
  rowRef: (id: string, el: HTMLLIElement | null) => void;
  onReadAgain: (c: KnowledgeSourceChannel) => void;
  onRemove: (c: KnowledgeSourceChannel) => void;
}

/** A slack source's channels, each with when reading started, the day it reads back to,
 *  the oldest day Slack returned, the copies kept that Slack no longer returns and what its
 *  status means, then how far Loom follows Slack's deletions and edits, and the notice with
 *  the channels it reads, followed ones included. The place's administrator reads a
 *  stopped channel again, and removes a deleted one from the source. */
function SlackChannelsSection({ detail, controls }: { detail: KnowledgeSourceDetail; controls: ChannelControls }) {
  const { busy, expired, headingId, rowRef, onReadAgain, onRemove } = controls;
  const channels = slackChannelsOf(detail);
  const follow = slackFollowLine(detail.sync);
  const old = detail.sync.slack_old_reply_edits_reflected_at;
  return (
    <section className="space-y-2">
      <SectionHeading label="Channels" level={4} count={channels.length} id={headingId} focusable />
      <ul className="divide-y divide-border text-sm">
        {channels.map((c) => {
          const words = channelStatusWords(c.status, channelName(c));
          return (
            <li key={c.id} ref={(el) => rowRef(c.id, el)} tabIndex={-1} className="flex items-start gap-2 py-1.5">
              <div className="min-w-0 flex-1">
                <div className="break-words">{channelLabel(c)}</div>
                {c.read_from && (
                  <div className="text-xs text-text-muted">Reading since {listTimeTitle(c.read_from)}</div>
                )}
                {c.read_floor && <div className="text-xs text-text-muted">Reading back to {utcDay(c.read_floor)}</div>}
                {c.oldest_seen && <div className="text-xs text-text-muted">Oldest seen {utcDay(c.oldest_seen)}</div>}
                {!!c.beyond_api_window && (
                  <div className="text-xs text-text-muted">{keptBeyondLine(c.beyond_api_window)}</div>
                )}
                {words && <div className="text-xs text-text-muted break-words">{words}</div>}
              </div>
              {!expired && canReadAgain(c.status) && (
                <Button
                  type="secondary"
                  htmlType="button"
                  className="shrink-0"
                  aria-label={`Read ${channelName(c)} again`}
                  disabled={busy !== null}
                  onClick={() => onReadAgain(c)}
                >
                  Read again…
                </Button>
              )}
              {!expired && c.status === "channel_not_found" && (
                <BusyButton
                  type="secondary"
                  htmlType="button"
                  className="shrink-0"
                  aria-label={`Remove ${channelName(c)} from this source`}
                  busy={busy === c.id}
                  disabled={busy !== null && busy !== c.id}
                  onClick={() => onRemove(c)}
                >
                  Remove from this source
                </BusyButton>
              )}
            </li>
          );
        })}
      </ul>
      <div className="space-y-0.5 text-xs text-text-muted">
        <p>{SLACK_DELETIONS_FOLLOWED}</p>
        {follow ? (
          <p className={follow.behind ? "text-warn" : undefined}>{follow.text}</p>
        ) : (
          <p>{SLACK_NOT_YET_REREAD}</p>
        )}
        {old && <p>Edits of replies in threads quiet for more than 7 days are reflected up to {listTimeTitle(old)}.</p>}
      </div>
      <SlackNotice
        notice={detail.notice ?? ""}
        names={okChannelNames(detail.channels)}
        lead="Post this in a channel again whenever its members need it."
      />
    </section>
  );
}

/** What a source's last turn did to the links its items state: the counts, and each
 *  reason the relation registry refused links for, with how many. The title names the
 *  turn, so a refusal that stops once its item stops changing reads as the last turn's.
 *  Nothing for an answer without the counts, or for a source the server shows none of. */
export function LinksLastPass({ detail }: { detail: KnowledgeSourceDetail }) {
  const links = linkCounts(detail);
  if (!links) return null;
  const when = listTimeTitle(detail.sync.last_synced_at);
  return (
    <section className="space-y-2">
      <SectionHeading label={when ? `Links, last pass (${when})` : "Links, last pass"} level={4} />
      <MetaList>
        {links.counts.map(([label, n]) => (
          <MetaRow key={label} label={label}>
            {fmtInt(n)}
          </MetaRow>
        ))}
        <MetaRow label="Refused">{fmtInt(links.refused.reduce((sum, [, n]) => sum + n, 0))}</MetaRow>
      </MetaList>
      {links.refused.length > 0 && (
        <ul aria-label="Links refused, by reason" className="space-y-0.5 text-xs">
          {links.refused.map(([reason, n]) => (
            <li key={reason}>
              <span className="font-mono">{reason}</span> {fmtInt(n)}
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

/**
 * How much of a source Loom has read: its progress line for every reader, and for the
 * place's administrator the controls over what it reads (a Slack source's channels, and
 * those its follow item found that wait for their notice) and what its last turn did to
 * its items' links. Another reader is told how many channels wait, never which.
 */
export function Coverage({
  org,
  namespace,
  detail,
  caller,
  hidden,
  channels,
  onWaitingChanged,
}: {
  org: string;
  namespace: string;
  detail: KnowledgeSourceDetail;
  caller: SourceCaller;
  /** The source's details are withheld from this caller. */
  hidden: boolean;
  channels: ChannelControls;
  /** Channels waiting for their notice were confirmed: the details are read again. */
  onWaitingChanged: () => void;
}) {
  const admin = coverageControlsShown(caller) && !hidden;
  const controls = admin && detail.kind === "slack";
  return (
    <div className="space-y-4">
      <MetaList>
        <MetaRow label="Progress">{progressText(detail)}</MetaRow>
      </MetaList>
      {admin && <LinksLastPass detail={detail} />}
      {controls ? (
        <>
          <WaitingChannels
            org={org}
            namespace={namespace}
            detail={detail}
            expired={channels.expired}
            focusAfterId={channels.headingId}
            onChanged={onWaitingChanged}
          />
          <SlackChannelsSection detail={detail} controls={channels} />
        </>
      ) : (
        !hidden && <WaitingCount detail={detail} />
      )}
    </div>
  );
}
