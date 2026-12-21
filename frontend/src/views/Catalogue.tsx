import { lazy, Suspense, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { readCatalog, type CatalogCard } from "../api/catalog";
import { ListTime, Loading, SectionHeading } from "../components/ui";
import { ListState } from "../components/ui/ListState";
import { mergeCatalog } from "../lib/catalogCard";
import { fmtInt } from "../lib/format";
import { useAbortableEffect } from "../lib/hooks";
import { isOpAbsent } from "../lib/opAbsent";
import { CatalogueCard } from "./CatalogueCard";

const SourceCardDialog = lazy(() => import("../flows/SourceCardDialog").then((m) => ({ default: m.SourceCardDialog })));

export const CATALOGUE_EMPTY_TITLE = "No source in this namespace yet";
export const CATALOGUE_EMPTY_ADMIN = "Add one from the Sources tab, or call";
export const CATALOGUE_EMPTY_READER = "A namespace admin adds sources with";
export const CATALOGUE_CUT = "More cards than this view reads. List them all with";
export const LINT_ABSENT = "Lint findings are not available from this server.";

type Read =
  | { kind: "loading" }
  | { kind: "error"; error: unknown }
  | { kind: "ready"; catalog: ReturnType<typeof mergeCatalog>; cut: boolean };

/**
 * The Library's Catalogue tab: each source's card as the server answers this caller, in
 * the server's order, then the repositories' document sets and the pushed sets. It reads
 * when it is shown (each switch to the tab mounts it again), on Refresh and when an Edit
 * card dialog it opened closes. A namespace admin's read asks for the lint findings; what
 * the cards show beyond a reader's is only what the server sent, so a reader's tab is the
 * API's answer to them. A server that does not serve the catalogue calls `onAbsent`.
 */
export function Catalogue({
  org,
  namespace,
  admin,
  onAbsent,
}: {
  org: string;
  namespace: string;
  admin: boolean;
  onAbsent: () => void;
}) {
  const [read, setRead] = useState<Read>({ kind: "loading" });
  const [busy, setBusy] = useState(true);
  // Bumped by Refresh, Retry and a closed Edit card dialog: the tab reads again.
  const [nonce, setNonce] = useState(0);
  const [editing, setEditing] = useState<string | null>(null);
  useAbortableEffect(
    async (signal, live) => {
      setBusy(true);
      try {
        const answer = await readCatalog({ org, namespace }, { lint: admin, signal });
        if (!live()) return;
        setRead({ kind: "ready", catalog: mergeCatalog(answer.pages), cut: answer.cut });
      } catch (e) {
        if (!live()) return;
        if (isOpAbsent(e)) {
          onAbsent();
          return;
        }
        setRead({ kind: "error", error: e });
      }
      setBusy(false);
    },
    [org, namespace, admin, nonce],
  );
  const again = () => setNonce((n) => n + 1);

  if (read.kind === "loading") return <Loading label="Loading the catalogue" />;
  if (read.kind === "error")
    return <ListState kind="error" things="the catalogue" error={read.error} onRetry={again} />;
  const { sources, repositorySets, pushedSets, summary, lintIgnored } = read.catalog;
  const siblings = sources.filter((c) => c.type === "source").map((c) => c.name);
  const cards = (list: CatalogCard[], level: 3 | 4) => (
    <ul className="space-y-3">
      {list.map((card) => (
        <li key={`${card.type}/${card.namespace}/${card.name}`}>
          <CatalogueCard
            card={card}
            summary={summary}
            level={level}
            onEdit={admin && card.type === "source" ? () => setEditing(card.name) : undefined}
          />
        </li>
      ))}
    </ul>
  );
  const empty = !sources.length && !repositorySets.length && !pushedSets.length;
  return (
    <div className="space-y-4" aria-busy={busy || undefined}>
      <div className="flex flex-wrap items-center justify-end gap-3">
        {admin && lintIgnored && <p className="mr-auto text-sm text-text-muted">{LINT_ABSENT}</p>}
        <Button type="secondary" htmlType="button" iconLeft="refresh" onClick={again}>
          Refresh
        </Button>
      </div>
      {empty ? (
        <ListState kind="empty" icon="cards" title={CATALOGUE_EMPTY_TITLE}>
          <p className="mt-2 max-w-md text-sm text-text-muted">
            {admin ? CATALOGUE_EMPTY_ADMIN : CATALOGUE_EMPTY_READER} <code>knowledge.source.add</code>.
          </p>
        </ListState>
      ) : (
        <>
          {sources.length > 0 && cards(sources, 3)}
          {repositorySets.length > 0 && (
            <section className="space-y-2">
              <SectionHeading label="Repository document sets" level={3} count={repositorySets.length} />
              {cards(repositorySets, 4)}
            </section>
          )}
          {pushedSets.length > 0 && (
            <section className="space-y-2">
              <SectionHeading label="Pushed sets" level={3} count={pushedSets.length} />
              <ul className="divide-y divide-border text-sm">
                {pushedSets.map((set) => (
                  <li key={`${set.namespace}/${set.tag}`} className="flex flex-wrap items-center gap-x-3 py-1.5">
                    <span className="font-mono text-xs">{set.tag}</span>
                    <span>{`${fmtInt(set.documents)} ${set.documents === 1 ? "document" : "documents"}`}</span>
                    {set.newest_at && (
                      <span className="text-text-muted">
                        newest <ListTime time={set.newest_at} quiet />
                      </span>
                    )}
                  </li>
                ))}
              </ul>
            </section>
          )}
        </>
      )}
      {read.cut && (
        <p className="text-sm text-text-muted">
          {CATALOGUE_CUT} <code>loom sources catalog</code>.
        </p>
      )}
      {editing && (
        <Suspense fallback={null}>
          <SourceCardDialog
            org={org}
            namespace={namespace}
            name={editing}
            siblings={siblings}
            onClose={() => {
              setEditing(null);
              again();
            }}
          />
        </Suspense>
      )}
    </div>
  );
}
