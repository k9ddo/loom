import { useEffect, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import {
  discardModelConfiguration,
  getModelStatus,
  resetModelConfiguration,
  retryModelConfiguration,
  saveModelConfiguration,
  validateModelConfiguration,
  type ModelStatus,
} from "../api/models";
import { ModelsForm } from "./ModelsForm";
import { Alert, Loading, Summary } from "../components/ui";
import { errorLine } from "../lib/errorWords";
import { forgetShared } from "../lib/sharedReads";

// The health answer says whether the server runs LLM jobs (`llm_jobs_enabled`), which a save or
// a reset can change: the next page that reads it reads it again.
const forgetHealth = () => forgetShared("health");

const PHASES: Record<string, string> = {
  drain: "Pausing agent requests",
  snapshot: "Copying stored data",
  rebuild: "Re-embedding stored data",
  verify: "Checking the new vectors",
  publish: "Switching to the new vectors",
  cleanup: "Removing temporary copies",
  activate: "Turning on the new model",
};
const ORDER = Object.keys(PHASES);
// By these steps every live table holds the new vectors: only a retry can finish.
const switched = (phase: unknown) => phase === "cleanup" || phase === "activate";

function RebuildProgress({ pending }: { pending: NonNullable<ModelStatus["pending"]> }) {
  const { phase, rows_done: rows, table_index: index, table_count: tables } = pending.progress;
  const step = typeof phase === "string" ? ORDER.indexOf(phase) : -1;
  const failed = pending.state === "failed";
  return (
    <>
      {step >= 0 && (
        <p>
          Step {step + 1} of {ORDER.length}: {PHASES[phase as string]}
          {(phase === "snapshot" || phase === "rebuild") && typeof index === "number" && typeof tables === "number"
            ? ` (table ${Math.min(index + 1, tables)} of ${tables})`
            : ""}
          {typeof rows === "number" && rows > 0 ? `, ${rows.toLocaleString()} rows processed` : ""}.
        </p>
      )}
      {failed && (
        <p>
          The rebuild stopped{step >= 0 ? ` at “${PHASES[phase as string].toLowerCase()}”` : ""}. Agent requests stay
          paused and stored data is kept. Retry resumes from the last checkpoint.
          {switched(phase)
            ? " Stored vectors already use the new model, so only a retry can finish this change."
            : " Discard keeps the models in force and resumes agent requests."}
        </p>
      )}
      <details className="mt-2 text-sm text-text-muted">
        <Summary>Technical details</Summary>
        {pending.error_code && <p>error: {pending.error_code}</p>}
        {Object.entries(pending.progress).map(([name, value]) => (
          <p key={name}>
            {name}: {value}
          </p>
        ))}
      </details>
    </>
  );
}

export function ModelsSettings() {
  const [status, setStatus] = useState<ModelStatus | null>(null);
  // A load error clears on the next good poll; an action's refusal stays until the next action.
  const [loadError, setLoadError] = useState("");
  const [error, setError] = useState("");
  const [reload, setReload] = useState(0);
  const [resetting, setResetting] = useState(false);
  const [confirmReset, setConfirmReset] = useState(false);
  const [retrying, setRetrying] = useState(false);
  const [confirmDiscard, setConfirmDiscard] = useState(false);
  const [discarding, setDiscarding] = useState(false);
  // Outlives the form, which remounts on the new version.
  const [saved, setSaved] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    let loading = false;
    const load = async () => {
      if (loading || controller.signal.aborted) return;
      loading = true;
      try {
        const next = await getModelStatus(controller.signal);
        if (!controller.signal.aborted) {
          setStatus(next);
          // The confirmation clears once a poll sees the change no longer failed.
          if (next.pending?.state !== "failed") setConfirmDiscard(false);
          setLoadError("");
        }
      } catch (e) {
        if (!controller.signal.aborted) setLoadError(`Couldn't load model settings: ${errorLine(e, { read: true })}`);
      } finally {
        loading = false;
      }
    };
    void load();
    const timer = window.setInterval(() => {
      if (!document.hidden) void load();
    }, 3000);
    return () => {
      controller.abort();
      window.clearInterval(timer);
    };
  }, [reload]);
  if (!status)
    return loadError ? (
      <Alert role="alert" state="danger" size="small" text={loadError} />
    ) : (
      <Loading label="Loading model settings" />
    );
  return (
    <div className="space-y-5">
      <p className="text-sm text-text-muted">
        Deployment-wide configuration · Source:{" "}
        {status.source === "dashboard" ? "saved dashboard settings" : "server environment"}. Saved dashboard settings
        take precedence over environment defaults.
      </p>
      {loadError && <Alert role="alert" state="danger" size="small" text={loadError} />}
      {error && <Alert role="alert" state="danger" size="small" text={error} />}
      {status.source === "dashboard" && !status.pending && (
        <div className="rounded-lg border border-border p-4">
          {confirmReset ? (
            <>
              <p>
                Remove dashboard overrides and use this server's startup environment? If the embedding space changes,
                Loom must rebuild before switching. This does not reload a changed .env file.
              </p>
              {/* The reset puts none in force at once: the queue then replays a waiting window unextracted. */}
              {status.environment_llm_provider === "none" && (
                <p className="mt-2">
                  This server's environment sets LOOM_LLM_PROVIDER=none: once applied, extraction, entity tagging,
                  conflict resolution and answer synthesis turn off, and extraction windows still waiting are stored
                  without extraction and not extracted later. Let the extraction queue drain first (
                  <code className="code-inline">loom memory extractions</code> shows 0 waiting in each namespace).
                </p>
              )}
              <div className="mt-3 flex flex-wrap justify-end gap-2">
                <Button type="secondary" htmlType="button" disabled={resetting} onClick={() => setConfirmReset(false)}>
                  Cancel
                </Button>
                <Button
                  type="primary"
                  htmlType="button"
                  loading={resetting}
                  onClick={async () => {
                    if (resetting) return;
                    setResetting(true);
                    setError("");
                    try {
                      await resetModelConfiguration(status.version);
                      forgetHealth();
                      setConfirmReset(false);
                      setReload((value) => value + 1);
                    } catch (e) {
                      setError(`Couldn't reset model settings: ${errorLine(e)}`);
                    } finally {
                      setResetting(false);
                    }
                  }}
                >
                  Confirm environment configuration
                </Button>
              </div>
            </>
          ) : (
            <Button type="secondary" htmlType="button" onClick={() => setConfirmReset(true)}>
              Use environment configuration
            </Button>
          )}
        </div>
      )}
      {status.pending ? (
        <Alert
          role="status"
          state={status.pending.state === "failed" ? "danger" : "info"}
          size="medium"
          text={
            <>
              <strong>Embedding configuration: {status.pending.state}</strong>
              <p>
                The new embedding model is not active until its rebuild completes. Existing source data is retained.
              </p>
              <RebuildProgress pending={status.pending} />
              {status.pending.state === "failed" &&
                (confirmDiscard && !switched(status.pending.progress.phase) ? (
                  <div className="mt-3">
                    <p>
                      Loom keeps the models in force, removes this rebuild's temporary tables and resumes agent
                      requests. Keys entered with this change are not kept.
                    </p>
                    <div className="mt-3 flex flex-wrap gap-2">
                      <Button
                        type="secondary"
                        htmlType="button"
                        disabled={discarding}
                        onClick={() => setConfirmDiscard(false)}
                      >
                        Cancel
                      </Button>
                      <Button
                        type="danger"
                        htmlType="button"
                        loading={discarding}
                        onClick={async () => {
                          if (!status.pending || discarding) return;
                          setDiscarding(true);
                          setError("");
                          try {
                            await discardModelConfiguration(status.pending.config_id);
                            setConfirmDiscard(false);
                            setReload((value) => value + 1);
                          } catch (e) {
                            setError(`Couldn't discard the change: ${errorLine(e)}`);
                          } finally {
                            setDiscarding(false);
                          }
                        }}
                      >
                        Confirm discard
                      </Button>
                    </div>
                  </div>
                ) : (
                  <div className="mt-3 flex flex-wrap gap-2">
                    <Button
                      type="primary"
                      htmlType="button"
                      loading={retrying}
                      onClick={async () => {
                        if (!status.pending || retrying) return;
                        setRetrying(true);
                        setError("");
                        try {
                          await retryModelConfiguration(status.pending.config_id);
                          setReload((value) => value + 1);
                        } catch (e) {
                          setError(`Couldn't retry the rebuild: ${errorLine(e)}`);
                        } finally {
                          setRetrying(false);
                        }
                      }}
                    >
                      Retry rebuild
                    </Button>
                    {!switched(status.pending.progress.phase) && (
                      <Button type="secondary" htmlType="button" onClick={() => setConfirmDiscard(true)}>
                        Discard change
                      </Button>
                    )}
                  </div>
                ))}
            </>
          }
        />
      ) : status.llm_provider === "vertex" ? (
        <div className="space-y-3">
          <h2>Models &amp; keys</h2>
          <Alert
            role="status"
            state="info"
            size="medium"
            text={
              <>
                <strong>Vertex AI · {status.llm_model}</strong>
                <p>Embedding model: {status.embedding_model}</p>
                <p>Configure Vertex AI and the embedding model in the server environment.</p>
              </>
            }
          />
        </div>
      ) : (
        <>
          {saved && (
            <Alert role="status" state="success" size="small" text="Saved. Loom is using the new configuration." />
          )}
          {status.source === "environment" && status.llm_provider === "none" && (
            <Alert
              role="status"
              state="info"
              size="medium"
              text={
                <>
                  <strong>No server-side LLM (LOOM_LLM_PROVIDER=none)</strong>
                  <p>
                    Extraction, entity tagging, conflict resolution and answer synthesis are off; search, the code index
                    and the dashboard work. Saving a configuration here turns on extraction, entity tagging and answer
                    synthesis with the LLM you choose. Unless LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED is set, a save also
                    turns on conflict resolution, which runs on LOOM_CONFLICT_RESOLVER_MODEL (Models & keys does not set
                    it) and needs that model's provider key.
                  </p>
                </>
              }
            />
          )}
          <ModelsForm
            key={status.version}
            status={status}
            onValidate={(configuration) => {
              setSaved(false);
              return validateModelConfiguration(configuration);
            }}
            onSave={async (configuration) => {
              await saveModelConfiguration(configuration);
              forgetHealth();
              setSaved(true);
              setReload((value) => value + 1);
            }}
          />
        </>
      )}
    </div>
  );
}
