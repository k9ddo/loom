import { useId, useState } from "react";
import { Badge, type BadgeState } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import type { CatalogCard, CatalogItem } from "../api/catalog";
import { CardClocks, Word } from "../components/CardClocks";
import { Chip, ListTime, MetaList, MetaRow, Panel, SectionHeading, TipTarget } from "../components/ui";
import {
  adviceWords,
  cardHeadline,
  CLOCK_WORDS,
  costLine,
  ITEMS_SHOWN,
  MIRRORED_SPEND_NOTE,
  probeLine,
  summaryFor,
  wordLines,
} from "../lib/catalogCard";
import { fmtDuration } from "../lib/duration";
import { fmtInt } from "../lib/format";
import { rateWords } from "../lib/knowledgeSources";
import { ARCHIVED, ARCHIVED_ON_LABEL, archivedText } from "../lib/sourceArchive";

export const EDIT_CARD = "Edit card…";
export const DESCRIPTION_WITHHELD = "Description withheld: it fails the card lint (see findings).";
export const TAGS_PENDING = "Tags are being applied to copies.";

const STATE_TONE: Readonly<Record<string, BadgeState>> = {
  current: "success",
  behind: "warning",
  not_syncing: "danger",
};

function ItemRow({ item }: { item: CatalogItem }) {
  const behind = item.content_state === "behind" ? CLOCK_WORDS.behind : null;
  return (
    <li className="py-1">
      <div className="flex flex-wrap items-center gap-x-2">
        <span className="font-medium">{item.name}</span>
        {/* An item an admin's access lists do not admit: its name and listing, no count. */}
        {item.visibility === "name_only" ? (
          <span className="text-text-muted">{item.listing_state || "name only"}</span>
        ) : (
          <>
            {item.documents !== null && (
              <span className="text-text-muted">{`${fmtInt(item.documents)} ${item.documents === 1 ? "document" : "documents"}`}</span>
            )}
            {item.listing_state === "stale" && <span className="text-text-muted">stale</span>}
            {behind && <Word worded={behind} />}
          </>
        )}
      </div>
      {item.description && <p className="text-text-muted">{item.description}</p>}
      {item.tags.length > 0 && (
        <div className="mt-0.5 flex flex-wrap gap-1">
          {item.tags.map((tag) => (
            <Chip key={tag} label={tag} outline mono target="none" />
          ))}
        </div>
      )}
    </li>
  );
}

/**
 * One catalogue card as the server answered it: its headline (name, kind and type, mode,
 * tier, state, authority grade), its description and tags, its clocks, capability words,
 * archive and items, the summary lines that name it and its probe. The spend, rate and
 * lint lines show only when the answer carries them, which is a namespace admin's; the
 * card computes none of them. `onEdit` (an admin's source card) opens its Edit card dialog.
 */
export function CatalogueCard({
  card,
  summary,
  level = 3,
  onEdit,
}: {
  card: CatalogCard;
  /** The read's summary lines; the card shows those that name it. */
  summary: readonly string[];
  level?: 3 | 4;
  onEdit?: () => void;
}) {
  const id = useId();
  const [all, setAll] = useState(false);
  const head = cardHeadline(card);
  // The answer carries lint findings to a namespace admin alone.
  const lint = card.card_lint;
  const admin = lint !== null;
  const withheld =
    card.description === null && (lint ?? []).some((f) => f.action === "refuse" && f.field === "description");
  const items = all ? card.items : card.items.slice(0, ITEMS_SHOWN);
  const probe = probeLine(card, admin);
  const words = wordLines(card.capabilities);
  const rate = card.rate ? rateWords(card.rate) : null;
  const lifecycle = card.lifecycle;
  return (
    <Panel as="section" aria-labelledby={id} className="space-y-2 text-sm">
      <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
        <SectionHeading label={card.name} level={level} id={id} />
        <Badge text={head.state} state={STATE_TONE[card.state] ?? "neutral"} size="sm" />
      </div>
      <p className="flex flex-wrap gap-x-1 text-xs text-text-muted">
        <span>{head.kind}</span>
        <span aria-hidden="true">·</span>
        <span>{head.type}</span>
        {head.mode && (
          <>
            <span aria-hidden="true">·</span>
            <Word worded={head.mode} />
          </>
        )}
        {head.tier && (
          <>
            <span aria-hidden="true">·</span>
            <Word worded={head.tier} />
          </>
        )}
        {head.authority && (
          <>
            <span aria-hidden="true">·</span>
            <Word worded={head.authority} />
          </>
        )}
      </p>
      {card.description ? (
        <p>{card.description}</p>
      ) : (
        withheld && <p className="text-text-muted">{DESCRIPTION_WITHHELD}</p>
      )}
      {card.tags.length > 0 && (
        <div className="flex flex-wrap gap-1">
          {card.tags.map((tag) => (
            <Chip key={tag} label={tag} outline mono target="none" />
          ))}
        </div>
      )}
      <MetaList>
        <MetaRow label="Documents">{card.documents === null ? "—" : fmtInt(card.documents)}</MetaRow>
        {card.facet_prefixes.length > 0 && (
          <MetaRow label="Filter with" mono>
            {card.facet_prefixes.join(", ")}
          </MetaRow>
        )}
        {card.clocks && (
          <MetaRow label="Clocks">
            <CardClocks clocks={card.clocks} />
          </MetaRow>
        )}
        {words.length > 0 && (
          <MetaRow label="Capabilities">
            {words.map((line) => (
              <div key={line}>{line}</div>
            ))}
          </MetaRow>
        )}
        {lifecycle && (
          <MetaRow label={lifecycle.status === "archived" ? ARCHIVED : ARCHIVED_ON_LABEL} tone="warn">
            {lifecycle.status === "archived"
              ? `${ARCHIVED_ON_LABEL} ${archivedText(lifecycle)}`
              : archivedText(lifecycle)}
          </MetaRow>
        )}
      </MetaList>
      {items.length > 0 && (
        <ul className="divide-y divide-border">
          {items.map((item) => (
            <ItemRow key={item.key} item={item} />
          ))}
        </ul>
      )}
      {!all && card.items.length > ITEMS_SHOWN && (
        <Button type="secondary" htmlType="button" onClick={() => setAll(true)}>
          {`Show all ${fmtInt(card.items.length)} items`}
        </Button>
      )}
      {summaryFor(card, summary).map((line) => (
        <p key={line} className="text-text-muted">
          {line}
        </p>
      ))}
      {card.pending_notice.map((p) => (
        <p key={p.item_key} className="text-text-muted">
          {p.age_s !== null
            ? `${p.name} waits for its notice (${fmtDuration(p.age_s * 1000)})`
            : `${p.name} waits for its notice`}
        </p>
      ))}
      {probe && <p className="text-warn">{probe}</p>}
      {card.tags_pending && <p className="text-text-muted">{TAGS_PENDING}</p>}
      {(card.cost_30d || rate || lint) && (
        <div className="space-y-1 border-t border-border pt-2">
          {card.cost_30d && (
            <p>
              {costLine(card.cost_30d)}
              {!card.cost_30d.includes_mirrors && <span className="text-text-muted">{` ${MIRRORED_SPEND_NOTE}`}</span>}
            </p>
          )}
          {rate && (
            <p>
              {"Rate: "}
              {rate.tip ? (
                <TipTarget tip={rate.tip} underline>
                  {rate.time ? (
                    <>
                      {rate.lead && `${rate.lead} `}
                      <ListTime time={rate.time} quiet />
                    </>
                  ) : (
                    rate.text
                  )}
                </TipTarget>
              ) : (
                rate.text
              )}
            </p>
          )}
          {lint && lint.length > 0 && (
            <ul aria-label="Lint findings">
              {lint.map((f) => (
                <li key={`${f.rule}/${f.field}/${f.detail}`}>
                  {`${f.action === "refuse" ? "Refused" : "Advice"}: ${adviceWords(f.rule)} · ${f.field} · ${f.detail} `}
                  <span className="font-mono text-xs text-text-muted">{f.rule}</span>
                </li>
              ))}
            </ul>
          )}
        </div>
      )}
      {onEdit && (
        <Button type="secondary" htmlType="button" onClick={onEdit}>
          {EDIT_CARD}
        </Button>
      )}
    </Panel>
  );
}
