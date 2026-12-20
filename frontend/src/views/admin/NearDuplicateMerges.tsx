import { useRef, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { Select } from "@clickhouse/click-ui/Select";
import { TextField } from "@clickhouse/click-ui/TextField";
import {
  ApiError,
  consolidateApply,
  consolidateMemories,
  listMemoryAgents,
  CONSOLIDATE_APPLY_MAX,
  CONSOLIDATE_MIN_AGE_SECONDS,
  CONSOLIDATE_READ,
  type ConsolidationApplyResult,
  type ConsolidationCluster,
  type ConsolidationPreview,
  type Scope,
} from "../../api";
import { useAbortableEffect } from "../../lib/hooks";
import { humanizeError } from "../../lib/errorWords";
import { NO_USER, USER, previewNote } from "../../lib/maintenanceWords";
import { confirmAction } from "../../components/ConfirmDialog";
import { mergeAdds } from "../../lib/upstream";
import { useRestingOn } from "../../lib/useRestingOn";
import { sharedHealth } from "../../lib/sharedReads";
import { toast } from "../../components/Toast";
import { ListState } from "../../components/ui/ListState";
import { Alert, Loading, Panel, SectionHeading, Unavailable } from "../../components/ui";

/** Why a preview is unavailable while the server runs no LLM job. */
const PREVIEW_NEEDS_LLM = "A preview needs the server's LLM, and LOOM_LLM_PROVIDER=none runs no server-side LLM job.";

/** The server's words while another merge of the same memories holds their claim. */
const CLAIM_HELD = "another merge of these memories is being applied";

const FAILED_BECAUSE: Record<string, string> = {
  blacklisted: "the merged text matches a blocked pattern",
  key_taken: "no key was free for the merged memory",
  embed_failed: "the merged text could not be embedded",
};

const plural = (n: number, one: string, many: string) => (n === 1 ? one : many);

/** A cluster the call that carried it did not get to: it is sent again. */
const notReached = (r: ConsolidationApplyResult | undefined) => r?.status === "skipped" && r.reason === "not_reached";

/** What one cluster's answer says on its card. */
export function mergeResultWords(r: ConsolidationApplyResult): string {
  const n = r.retired_keys?.length ?? 0;
  if (r.status === "applied") {
    const kept = r.reason === "members_left_live" ? " One that changed meanwhile was kept." : "";
    return `Merged into ${r.canonical_key}; ${n} ${plural(n, "memory", "memories")} deleted.${kept}`;
  }
  if (r.status === "already_applied") return "Already merged.";
  if (r.status === "failed") return `Not merged: ${FAILED_BECAUSE[r.reason] ?? r.reason}.`;
  if (r.status !== "skipped") return `Not merged (${r.status}).`;
  if (r.reason === "changed") return "A memory of this cluster changed since the preview. Not merged.";
  if (r.reason === "unsafe_merge") return "Not merged: the merged text lost a detail.";
  if (r.reason === "checks_required") return "Not merged: a required regression suite covers one of its keys.";
  if (r.reason === "not_reached") return "Not reached in this call.";
  return `Not merged (${r.reason || r.status}).`;
}

/**
 * Near-duplicates to merge — one agent's near-duplicates, those of the user named or of
 * no user, previewed with a model call per cluster and nothing written, then merged
 * cluster by cluster: only the ticked ones are sent, each written as it was previewed.
 */
export function NearDuplicateMerges({ scope, onDone }: { scope: Scope; onDone: () => void }) {
  const [agents, setAgents] = useState<string[]>([]);
  const [agentsFailed, setAgentsFailed] = useState(false);
  const [agent, setAgent] = useState("");
  // The user whose memories are previewed and merged, as typed; empty for those of no user.
  const [user, setUser] = useState("");
  const [preview, setPreview] = useState<ConsolidationPreview | null>(null);
  const [previewing, setPreviewing] = useState(false);
  const [previewError, setPreviewError] = useState<unknown>(null);
  const [ticked, setTicked] = useState<ReadonlySet<string>>(new Set());
  const [results, setResults] = useState<Record<string, ConsolidationApplyResult>>({});
  const [merging, setMerging] = useState(false);
  const [mergeError, setMergeError] = useState<unknown>(null);
  // The preview in force: an answer to an earlier one, or for another agent or user, is dropped.
  const run = useRef(0);
  // Whether the health answer says the server runs no LLM job, when memory.consolidate
  // refuses with LLM_DISABLED: no preview, and no Retry of one. Absent (a server a release
  // behind) or not read yet, the preview stays offered.
  const [llmOff, setLlmOff] = useState(false);
  useAbortableEffect(async (_signal, live) => {
    const health = await sharedHealth();
    if (live()) setLlmOff(health?.llm_jobs_enabled === false);
  }, []);

  const discard = () => {
    run.current += 1;
    setPreview(null);
    setPreviewing(false);
    setPreviewError(null);
    setTicked(new Set());
    setResults({});
    setMergeError(null);
  };

  useAbortableEffect(
    (signal, live) => {
      setAgentsFailed(false);
      setAgent("");
      setUser("");
      discard();
      listMemoryAgents(scope, { signal })
        .then((a) => live() && setAgents(a.filter((x) => x !== "-")))
        .catch(() => {
          if (!live()) return;
          setAgents([]);
          setAgentsFailed(true);
        });
    },
    [scope.org, scope.namespace],
  );

  const pick = (next: string) => {
    discard();
    setAgent(next);
  };

  // A preview is of one user's memories: an edit of the field leaves none on screen, so
  // the user a merge is sent under is the one its clusters were previewed for.
  const typeUser = (next: string) => {
    discard();
    setUser(next);
  };

  const runPreview = async () => {
    discard();
    const mine = run.current;
    setPreviewing(true);
    try {
      const answer = await consolidateMemories(scope, agent, user.trim());
      if (run.current === mine) setPreview(answer);
    } catch (e) {
      if (run.current === mine) setPreviewError(e);
    } finally {
      if (run.current === mine) setPreviewing(false);
    }
  };

  const clusters = preview?.consolidated ?? [];
  // A replica a release behind answers a preview with no hashes: nothing of it can be merged.
  const hashless = clusters.some((c) => !c.cluster_hash);
  const hashOf = (c: ConsolidationCluster) => c.cluster_hash ?? "";
  /** Clusters with no final answer yet: the ones a checkbox is offered for. */
  const open = hashless ? [] : clusters.filter((c) => !results[hashOf(c)] || notReached(results[hashOf(c)]));
  const chosen = open.filter((c) => ticked.has(hashOf(c)));
  // How many memories rest on the memories the ticked merges delete.
  const mergeResting = useRestingOn(
    scope,
    chosen.flatMap((c) => c.merged_keys),
  );
  const busy = previewing || merging;

  const tick = (hash: string, on: boolean) =>
    setTicked((prev) => {
      const next = new Set(prev);
      if (on) next.add(hash);
      else next.delete(hash);
      return next;
    });

  const merge = async () => {
    const n = chosen.length;
    const mine = run.current;
    // Held from the click, so no preview and no other agent starts under the confirmation.
    setMerging(true);
    const answered: Record<string, ConsolidationApplyResult> = {};
    try {
      // It deletes the merged memories, so it asks as a deletion does.
      const ok = await confirmAction({
        title: `Merge ${n} ${plural(n, "cluster", "clusters")}?`,
        message: `Each becomes one merged memory, and the memories merged into it are deleted. No model call is made.${
          mergeResting ? ` ${mergeAdds(mergeResting.n, mergeResting.atLeast)}` : ""
        }`,
        confirmLabel: "Merge",
        danger: true,
      });
      if (!ok || run.current !== mine) return;
      // Only now: a declined confirmation sends nothing, so an earlier failure's reason stays.
      setMergeError(null);
      let pending = chosen;
      while (pending.length > 0) {
        const batch = pending.slice(0, CONSOLIDATE_APPLY_MAX);
        const answer = await consolidateApply(scope, agent, batch, user.trim());
        for (const r of answer.clusters ?? []) answered[r.cluster_hash] = r;
        // The preview these clusters came from is gone (another namespace was opened):
        // nothing more of it is sent, and its answers have no card to land on.
        if (run.current !== mine) return;
        setResults((prev) => ({ ...prev, ...answered }));
        const reached = new Set(
          batch.map(hashOf).filter((hash) => answered[hash] !== undefined && !notReached(answered[hash])),
        );
        setTicked((prev) => new Set([...prev].filter((hash) => !reached.has(hash))));
        // A call that reached none of its clusters: sending them again would not end.
        if (reached.size === 0) break;
        pending = pending.filter((c) => !reached.has(hashOf(c)));
      }
      const said = chosen.map((c) => answered[hashOf(c)]?.status);
      const merged = said.filter((s) => s === "applied" || s === "already_applied").length;
      const skipped = said.filter((s) => s === "skipped").length;
      // A call that reached none of its clusters ends the run: the clusters after it were not sent.
      const unsent = said.filter((s) => s === undefined).length;
      const rest = unsent > 0 ? `, ${unsent} not sent` : "";
      toast(
        `Merged ${merged} of ${n} ${plural(n, "cluster", "clusters")}; ${skipped} skipped, ${n - merged - skipped - unsent} failed${rest}.`,
        merged === n ? "ok" : "info",
      );
    } catch (e) {
      // The request's clusters and the unsent ones stay ticked.
      if (run.current === mine) setMergeError(e);
    } finally {
      setMerging(false);
      if (Object.keys(answered).length > 0) onDone();
    }
  };

  const hours = CONSOLIDATE_MIN_AGE_SECONDS / 3600;
  const held = preview?.clusters_checks_required ?? 0;
  // A summary a required suite refused is counted as failed and as held: every cluster is
  // previewed, held or left for another reason, so each is named once.
  const left = preview ? Math.max(0, preview.clusters_found - clusters.length - held) : 0;
  const lossy = preview?.clusters_refused_lossy ?? 0;

  return (
    <section aria-busy={busy || undefined}>
      <SectionHeading label="Near-duplicates to merge" level={2} />
      <div className="mt-2 flex flex-wrap items-end gap-2">
        <div className="min-w-[200px]">
          <Select
            id="consolidate-agent"
            label="Agent"
            value={agent || undefined}
            onSelect={pick}
            placeholder={
              agentsFailed
                ? "Couldn't load the agents"
                : agents.length === 0
                  ? "No agent has written here"
                  : "Pick an agent"
            }
            disabled={agents.length === 0 || merging}
          >
            {agents.map((a) => (
              <Select.Item key={a} value={a}>
                {a}
              </Select.Item>
            ))}
          </Select>
        </div>
        <div className="min-w-[200px]">
          <TextField
            id="consolidate-user"
            label={USER}
            placeholder={NO_USER}
            value={user}
            onChange={typeUser}
            disabled={merging}
          />
        </div>
        {/* Not natively disabled while unavailable: the reason stays reachable. */}
        <Unavailable reason={llmOff ? PREVIEW_NEEDS_LLM : null}>
          <Button
            type="secondary"
            htmlType="button"
            disabled={!llmOff && (busy || !agent)}
            onClick={() => void runPreview()}
          >
            Preview merges
          </Button>
        </Unavailable>
      </div>
      <p className="mt-2 text-xs text-text-muted">{previewNote(CONSOLIDATE_READ, hours, user.trim())}</p>
      {llmOff && <p className="mt-1 text-xs text-text-muted">{PREVIEW_NEEDS_LLM}</p>}

      {previewing && (
        <div className="mt-3">
          <Loading label="Previewing merges" layout="inline" />
          <p className="mt-1 text-xs text-text-muted">One model call for each cluster; this can take minutes.</p>
        </div>
      )}
      {previewError !== null && !llmOff && (
        <div className="mt-3">
          <ListState kind="error" things="the merge preview" error={previewError} onRetry={() => void runPreview()} />
        </div>
      )}

      {preview && (
        <div className="mt-3 space-y-3">
          {preview.clusters_found === 0 && (
            <p className="text-sm text-text-muted">
              Read {preview.examined} of {agent}'s memories: no near-duplicates.
            </p>
          )}
          {left > 0 && (
            <p className="text-sm text-text-muted">
              {left} {plural(left, "cluster", "clusters")} left as {plural(left, "it was", "they were")}: the merge
              could not be made{lossy > 0 && ` (${lossy} because it lost a detail)`}.
            </p>
          )}
          {held > 0 && (
            <p className="text-sm text-text-muted">
              {held} {plural(held, "cluster", "clusters")} left alone because a required regression suite covers a key.
            </p>
          )}
          {hashless && (
            <Alert
              role="status"
              state="warning"
              text="This preview carries no merge hashes, so nothing can be merged from it. Preview again in a moment."
            />
          )}
          {mergeError !== null && <Alert role="alert" state="danger" text={mergeErrorWords(mergeError)} />}
          {!hashless && clusters.length > 0 && (
            <div className="flex flex-wrap items-center gap-3">
              <Checkbox
                label="Select all"
                checked={open.length > 0 && chosen.length === open.length}
                disabled={busy || open.length === 0}
                onCheckedChange={(on) => setTicked(new Set(on === true ? open.map(hashOf) : []))}
              />
              <span className="text-xs text-text-muted">
                {chosen.length} of {open.length} selected
              </span>
              <Button
                type="primary"
                htmlType="button"
                disabled={busy || chosen.length === 0}
                onClick={() => void merge()}
              >
                Merge selected ({chosen.length})
              </Button>
            </div>
          )}
          <ul className="space-y-3">
            {clusters.map((c, i) => {
              const hash = hashOf(c);
              const result = hash ? results[hash] : undefined;
              return (
                <ClusterCard
                  // A preview with no hashes has only the list's order to tell clusters apart.
                  key={hash || i}
                  cluster={c}
                  result={result}
                  selectable={!hashless && (!result || notReached(result))}
                  ticked={ticked.has(hash)}
                  busy={busy}
                  onTick={(on) => tick(hash, on)}
                  onPreviewAgain={() => void runPreview()}
                />
              );
            })}
          </ul>
        </div>
      )}
    </section>
  );
}

/** A failed merge request in words: a held claim as what to do, any other as the server's reason. */
function mergeErrorWords(e: unknown): string {
  if (e instanceof ApiError && e.status === 503 && e.serverMessage.includes(CLAIM_HELD))
    return "Another merge of this agent's memories is running. Try again in a moment.";
  return `The merge stopped: ${humanizeError(e, { bare: true })}`;
}

function ClusterCard({
  cluster,
  result,
  selectable,
  ticked,
  busy,
  onTick,
  onPreviewAgain,
}: {
  cluster: ConsolidationCluster;
  result: ConsolidationApplyResult | undefined;
  /** No final answer yet, in a preview that carries hashes. */
  selectable: boolean;
  ticked: boolean;
  busy: boolean;
  onTick: (on: boolean) => void;
  onPreviewAgain: () => void;
}) {
  const members = cluster.members ?? [];
  return (
    <li>
      <Panel>
        {selectable && (
          <Checkbox
            label={`Merge into ${cluster.canonical_key}`}
            checked={ticked}
            disabled={busy}
            onCheckedChange={(on) => onTick(on === true)}
          />
        )}
        <p className="mt-2 text-xs text-text-muted">
          Merged memory <span className="font-mono text-text">{cluster.canonical_key}</span>
        </p>
        <p className="mt-1 text-sm whitespace-pre-wrap break-words">{cluster.canonical_value}</p>
        <p className="mt-3 text-xs text-text-muted">Merges {cluster.cluster_size} memories</p>
        <ul className="mt-1 space-y-2">
          {members.map((m) => (
            <li key={m.memory_id}>
              <span className="font-mono text-xs">{m.memory_key}</span>
              <p className="text-sm whitespace-pre-wrap break-words">
                {m.value}
                {m.value_truncated && "…"}
              </p>
            </li>
          ))}
          {/* A server a release behind names the merged keys and sends no member. */}
          {members.length === 0 &&
            cluster.merged_keys.map((key) => (
              <li key={key} className="font-mono text-xs">
                {key}
              </li>
            ))}
        </ul>
        {result && (
          <div className="mt-3 flex flex-wrap items-center gap-2" role="status">
            <p className="text-sm">{mergeResultWords(result)}</p>
            {result.status === "skipped" && result.reason === "changed" && (
              <Button type="secondary" htmlType="button" disabled={busy} onClick={onPreviewAgain}>
                Preview again
              </Button>
            )}
          </div>
        )}
      </Panel>
    </li>
  );
}
