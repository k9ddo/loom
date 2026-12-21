import { Button } from "@clickhouse/click-ui/Button";
import { CopyButton } from "../components/CopyButton";
import { holdsAdminGrant } from "../lib/namespaceUpdate";
import { useNamespaceRole } from "../lib/namespaceRole";
import { useStore } from "../lib/state";

/** Whether the caller administers `namespace`, which `knowledge.ingest_retry` needs. */
export function useAdministers(namespace: string): boolean {
  const whoami = useStore((s) => s.whoami);
  const mine = useStore((s) => s.myNamespaces);
  const held = useNamespaceRole(namespace);
  return holdsAdminGrant(
    whoami,
    mine?.find((g) => g.namespace === namespace),
    held,
  );
}

/** What a namespace admin, or anyone else, does with a failed job: the line after its error. */
export function retryLine(ingestionId: string, namespace: string, admin: boolean): string {
  return admin
    ? `To retry later: loom call knowledge.ingest_retry ingestion_id=${ingestionId}`
    : `An admin of ${namespace} can retry it by its id.`;
}

/**
 * A failed ingest job's id with Copy, for every caller: no list keeps past jobs, and the
 * dialog's rows last only while it is open. A namespace admin also gets Retry
 * (`knowledge.ingest_retry`, when `onRetry` is given) and the command that retries it later;
 * anyone else the admin to hand the id to.
 */
export function FailedJob({
  ingestionId,
  namespace,
  onRetry,
  retrying = false,
}: {
  ingestionId: string;
  namespace: string;
  onRetry?: () => void;
  retrying?: boolean;
}) {
  const admin = useAdministers(namespace);
  return (
    <div className="flex flex-col items-start gap-1 text-xs">
      <div className="flex flex-wrap items-center gap-2">
        <span>
          {"Job "}
          <code className="font-mono break-all">{ingestionId}</code>
        </span>
        <CopyButton text={ingestionId} label="Copy" ariaLabel={`Copy the job id ${ingestionId}`} />
        {admin && onRetry && (
          <Button type="secondary" htmlType="button" disabled={retrying} onClick={onRetry}>
            {retrying ? "Retrying…" : "Retry"}
          </Button>
        )}
      </div>
      <p className="m-0 text-text-muted">{retryLine(ingestionId, namespace, admin)}</p>
    </div>
  );
}
