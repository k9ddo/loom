import { useId, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { readCardClocks, type CatalogCard, type SourceCardSummary } from "../../api/catalog";
import { CardClocks, Word } from "../../components/CardClocks";
import { Chip, MetaList, MetaRow, SectionHeading } from "../../components/ui";
import { AUTHORITY_WORDS, TIER_WORDS, wordsOf } from "../../lib/catalogCard";
import { errorRequestId } from "../../lib/errors";
import { useAbortableEffect } from "../../lib/hooks";
import { isOpAbsent } from "../../lib/opAbsent";

export const CLOCKS_UNREAD = "Clocks could not be read.";

type Clocks =
  | { kind: "loading" | "absent" }
  | { kind: "error"; error: unknown }
  | { kind: "ready"; card: CatalogCard | null };

/**
 * A source's card at the top of its Overview, for every reader of its place: the
 * description, tags and authority grade from the details' card, and the clocks and the
 * quality tier from one catalogue read of the source. These are the details' only clocks.
 * A server without the card shows none of its lines, and one without the catalogue no
 * clock or tier; a failed read says so with its request id. `onEdit` (the place's
 * administrator) opens the Edit card dialog.
 */
export function CardBlock({
  org,
  namespace,
  name,
  card,
  onEdit,
}: {
  org: string;
  namespace: string;
  name: string;
  /** The details' card; undefined from a server without it. */
  card: Partial<SourceCardSummary> | null | undefined;
  onEdit?: () => void;
}) {
  const id = useId();
  const [clocks, setClocks] = useState<Clocks>({ kind: "loading" });
  useAbortableEffect(
    async (signal, live) => {
      try {
        const read = await readCardClocks({ org, namespace }, name, { signal });
        if (live()) setClocks({ kind: "ready", card: read });
      } catch (e) {
        if (live()) setClocks(isOpAbsent(e) ? { kind: "absent" } : { kind: "error", error: e });
      }
    },
    [org, namespace, name],
  );
  const read = clocks.kind === "ready" ? clocks.card : null;
  const tier = read ? wordsOf(TIER_WORDS, read.quality_tier) : null;
  const authority = card ? wordsOf(AUTHORITY_WORDS, card.authority ?? "unrated") : null;
  const edit = onEdit && card !== undefined;
  const requestId = clocks.kind === "error" ? errorRequestId(clocks.error) : "";
  if (!card && !read?.clocks && !tier && clocks.kind !== "error" && !edit) return null;
  return (
    <section aria-labelledby={id} className="space-y-2">
      <SectionHeading label="Card" level={4} id={id} />
      {card?.description && <p className="text-sm">{card.description}</p>}
      {!!card?.tags?.length && (
        <div className="flex flex-wrap gap-1">
          {card.tags.map((tag) => (
            <Chip key={tag} label={tag} outline mono target="none" />
          ))}
        </div>
      )}
      {(authority || tier || read?.clocks) && (
        <MetaList>
          {authority && (
            <MetaRow label="Authority">
              <Word worded={authority} />
            </MetaRow>
          )}
          {tier && (
            <MetaRow label="Tier">
              <Word worded={tier} />
            </MetaRow>
          )}
          {read?.clocks && (
            <MetaRow label="Clocks">
              <CardClocks clocks={read.clocks} />
            </MetaRow>
          )}
        </MetaList>
      )}
      {clocks.kind === "error" && (
        <div className="text-sm">
          <p className="text-text-muted">{CLOCKS_UNREAD}</p>
          {requestId && <p className="font-mono text-xs text-text-muted">{`request id ${requestId}`}</p>}
        </div>
      )}
      {edit && (
        <Button type="secondary" htmlType="button" onClick={onEdit}>
          Edit card…
        </Button>
      )}
    </section>
  );
}
