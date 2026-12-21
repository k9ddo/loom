import type { MyNamespaceEntry, WhoAmI } from "../../api";
import { roleOnNamespace } from "../../lib/namespaceRole";

/** The active namespaces `whoami` administers, by name, sorted: Health shows its Sources tab
 *  to whoever administers one, and a namespace admin's tab reads each of them. */
export function administered(whoami: WhoAmI | null, mine: MyNamespaceEntry[] | null): string[] {
  if (!whoami || !mine) return [];
  return mine
    .filter((m) => m.status !== "pending" && roleOnNamespace(whoami, mine, m.namespace) === "admin")
    .map((m) => m.namespace)
    .sort();
}
