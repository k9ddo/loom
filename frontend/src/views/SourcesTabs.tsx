import { lazy, Suspense, useReducer, useState, type ReactNode } from "react";
import { Tabs } from "@clickhouse/click-ui/Tabs";
import { TabTrigger } from "../components/ui/TabTrigger";
import { oneOf } from "../lib/oneOf";
import { setViewParam } from "../lib/state";
import { useUrlParam } from "../lib/useUrlParam";

const Catalogue = lazy(() => import("./Catalogue").then((m) => ({ default: m.Catalogue })));

type SourcesTab = "sources" | "catalogue" | "live";

/** One name per tab of the Library's Sources panel. */
export const SOURCES_TABS: Record<SourcesTab, string> = { sources: "Sources", catalogue: "Catalogue", live: "Live" };
const TAB_IDS = Object.keys(SOURCES_TABS) as SourcesTab[];

/** What the Live tab says until this server serves what fills it. */
export const LIVE_EMPTY = "Live sources show here once this server serves them.";

/**
 * The Library's Sources panel: the namespace's document sources, their catalogue cards and
 * its live sources, one tab each, for every reader. The open tab is in the address
 * (`?sources_tab=`; none is Sources), so a link opens it. The Catalogue reads each time it
 * is shown, never on the Library's load, and a server that does not serve the catalogue
 * drops its tab. Live reads nothing.
 */
export function SourcesTabs({
  list,
  org,
  namespace,
  admin,
}: {
  list: ReactNode;
  org: string;
  namespace: string;
  /** The caller administers the namespace: their cards carry spend, rate and lint. */
  admin: boolean;
}) {
  // `setViewParam` patches the address without drawing its readers again: the page draws
  // again itself, and an unknown value reads as Sources.
  const [, redraw] = useReducer((n: number) => n + 1, 0);
  // The server answered that it does not serve the catalogue: its tab leaves.
  const [catalogueAbsent, setCatalogueAbsent] = useState(false);
  const shown = catalogueAbsent ? TAB_IDS.filter((id) => id !== "catalogue") : TAB_IDS;
  const tab = oneOf(shown, useUrlParam("sources_tab")) ?? "sources";
  const select = (next: SourcesTab) => {
    setViewParam("sources_tab", next === "sources" ? null : next);
    redraw();
  };
  return (
    <Tabs value={tab} onValueChange={(v) => select(oneOf(TAB_IDS, v) ?? "sources")}>
      <Tabs.TriggersList className="mb-3" aria-label="Document sources">
        {shown.map((id) => (
          <TabTrigger key={id} value={id}>
            {SOURCES_TABS[id]}
          </TabTrigger>
        ))}
      </Tabs.TriggersList>
      <Tabs.Content value="sources">{list}</Tabs.Content>
      {/* Its content mounts while the tab is open, so each switch to it reads again. */}
      {!catalogueAbsent && (
        <Tabs.Content value="catalogue">
          <Suspense fallback={null}>
            <Catalogue
              org={org}
              namespace={namespace}
              admin={admin}
              onAbsent={() => {
                setCatalogueAbsent(true);
                select("sources");
              }}
            />
          </Suspense>
        </Tabs.Content>
      )}
      <Tabs.Content value="live">
        <p className="text-sm text-text-muted">{LIVE_EMPTY}</p>
      </Tabs.Content>
    </Tabs>
  );
}
