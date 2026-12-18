// The view chunks by name. React.lazy in App.tsx loads a view through its loader here
// the first time the view renders, once boot has an identity (after whoami, list_mine or
// both); boot calls the same loader for the view the address names as soon as it has the
// address, so a deep link does not wait for those reads and then the chunk. One import()
// per view: each carries the list of chunks its view loads, which the entry chunk would
// hold a second time for a second import().
import type { ComponentType } from "react";
import type { View } from "../lib/state";

export const VIEW_LOADERS = {
  memories: () => import("./Recent").then((m) => m.Recent),
  recall: () => import("./RecallLab").then((m) => m.RecallLab),
  "copy-rules": () => import("./CopyRules").then((m) => m.CopyRules),
  profile: () => import("./Profile").then((m) => m.Profile),
  knowledge: () => import("./Documents").then((m) => m.Documents),
  skills: () => import("./Skills").then((m) => m.Skills),
  sharing: () => import("./Sharing").then((m) => m.Sharing),
  sessions: () => import("./Conversations").then((m) => m.Conversations),
  runs: () => import("./Runs").then((m) => m.Runs),
  graph: () => import("./Graph").then((m) => m.GraphExplorer),
  browse: () => import("./Browse").then((m) => m.Browse),
  code: () => import("./Code").then((m) => m.CodeView),
  tasks: () => import("./Tasks").then((m) => m.Tasks),
  setup: () => import("./Setup").then((m) => m.Setup),
  "connected-accounts": () => import("./ConnectedAccounts").then((m) => m.ConnectedAccounts),
  "worker-connect": () => import("./WorkerConnectCallback").then((m) => m.WorkerConnectCallback),
  "admin:review_queue": () => import("./admin/ReviewQueue").then((m) => m.ReviewQueue),
  "admin:health": () => import("./admin/Health").then((m) => m.Health),
  "admin:guardrails": () => import("./admin/Blacklist").then((m) => m.Blacklist),
  "admin:policies": () => import("./admin/Policies").then((m) => m.Policies),
  "admin:legal_holds": () => import("./admin/LegalHolds").then((m) => m.LegalHolds),
  "admin:suites": () => import("./admin/Suites").then((m) => m.Suites),
  "admin:activity": () => import("./admin/Audit").then((m) => m.Audit),
  "admin:usage": () => import("./admin/Spending").then((m) => m.Spending),
  "admin:users": () => import("./admin/Users").then((m) => m.Users),
  "admin:orgs": () => import("./admin/Orgs").then((m) => m.Orgs),
  "admin:settings": () => import("./admin/DeploymentSettings").then((m) => m.DeploymentSettings),
  "admin:transfers": () => import("./admin/Transfers").then((m) => m.Transfers),
  "admin:deployment": () => import("./admin/Deployment").then((m) => m.Deployment),
} satisfies Record<View, () => Promise<ComponentType>>;

/** Start loading a view's chunk; failures are the lazy boundary's to report. */
export function preloadView(view: View): void {
  void VIEW_LOADERS[view]().catch(() => {
    /* the Suspense boundary surfaces a failed chunk */
  });
}
