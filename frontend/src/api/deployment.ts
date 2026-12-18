/**
 * The deployment's stores and moves (`deployment.status`, a platform admin's): its shape,
 * each store with no credentials, the memory authority, the moves its stores took part in,
 * and the moves open to it. A move runs from the CLI with the deployment stopped.
 */
import { post } from "../api";
import type { RequestOpts } from "../api";

export type DeploymentShape = "lite" | "clickhouse" | "clickhouse+postgres";

/** One store (`server/identity/api/models_deployment.py`). */
export interface DeploymentStore {
  kind: "chdb" | "clickhouse" | "postgres";
  address: string;
  version: string;
  secure: boolean;
}

export interface DeploymentMove {
  move_id: string;
  role: "source" | "target";
  source: string;
  target: string;
  from_shape: DeploymentShape;
  to_shape: DeploymentShape;
  state: "copying" | "copied" | "moved" | "released";
  started_at: string;
  updated_at: string;
  actor: string;
}

export interface DeploymentNextMove {
  to_shape: DeploymentShape;
  what: string;
  command: string;
}

export interface DeploymentBringIn {
  what: string;
  command: string;
}

export interface DeploymentStatus {
  shape: DeploymentShape;
  deployment_id: string;
  authority: "clickhouse" | "postgres";
  authority_epoch: number;
  clickhouse: DeploymentStore;
  postgres: DeploymentStore | null;
  version: string;
  build_commit: string;
  moves: DeploymentMove[];
  next_moves: DeploymentNextMove[];
  bring_in: DeploymentBringIn[];
}

export function getDeploymentStatus(opts: RequestOpts = {}): Promise<DeploymentStatus> {
  return post<DeploymentStatus>("/v1/deployment.status", { moves_limit: 50 }, opts.signal);
}
