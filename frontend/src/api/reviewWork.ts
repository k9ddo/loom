// What waits in the Review queue: namespace.worklist answers that count every kind and list
// none (`count_only`). The sidebar's badge and the Review queue's tabs both read them, so
// they say the same numbers. Apart from `api/assistant.ts`: the badge loads at boot, and
// the badge importing the assistant's client would put all of it in the boot chunk.
import { post } from "../api";
import type { Identity } from "../api";
import { RANK, type MinRole } from "../lib/canCall";
import type { NamespaceRole } from "../lib/namespaceRole";

/** Every kind the Review queue counts, in the worklist's order. A server a release behind
 *  names the kinds it does not know in `unknown_kinds`. */
export const REVIEW_KINDS = [
  "conflict",
  "definition_dispute",
  "user_contradicted",
  "evidence_changed",
  "upstream_changed",
  "stale_section",
  "stale_term",
  "report",
  "stale_verification",
  "review",
  "discussion_decision",
  "proposal",
  "duplicate",
  "learning",
  "curator_draft",
  "skill_draft",
  "document_draft",
  "suite_draft",
  "channel_pending_notice",
  "question",
  "correction",
];

/** The most kinds one namespace.worklist call names (`kinds`' bound), on a replica a release
 *  behind too, so the counts are read in calls of at most this many. */
export const KINDS_PER_READ = 20;

/** One kind's count: its decisions, whether the count is a floor, and the role that settles
 *  one. The decisions are the open conflicts (`open_conflicts`: two conflicted rows that
 *  name each other are one conflict), the changed upstreams (`groups_total`), else the
 *  rows (`total`); a server a release behind sends no `open_conflicts`, so there its
 *  conflicted rows count. */
export interface KindCount {
  n: number;
  capped: boolean;
  settleRole: string;
}

export interface ReviewWork {
  counts: Record<string, KindCount>;
  /** The kinds not shown to the caller's role: nothing says whether any waits. */
  hidden: string[];
  /** The kinds whose count is not known: the read failed, or the server does not know the
   *  kind. */
  unknown: string[];
}

interface Answer {
  kinds?: {
    kind: string;
    total: number;
    capped?: boolean;
    groups_total?: number | null;
    open_conflicts?: number | null;
    settle_role?: string;
  }[];
  not_listed?: { kind: string; cause: string }[];
  unknown_kinds?: string[];
}

/** The counts, read in parallel calls of at most `KINDS_PER_READ` kinds; one failed call
 *  fails the read. `fresh` reads them with sequential consistency, so a count asked right
 *  after a decision holds it whichever replica answers. A server a release behind ignores it. */
export async function readReviewWork(
  id: Pick<Identity, "org" | "namespace">,
  opts: { fresh?: boolean } = {},
): Promise<ReviewWork> {
  const reads: Promise<Answer>[] = [];
  for (let at = 0; at < REVIEW_KINDS.length; at += KINDS_PER_READ)
    reads.push(
      post<Answer>("/v1/namespace.worklist", {
        org: id.org,
        namespace: id.namespace,
        kinds: REVIEW_KINDS.slice(at, at + KINDS_PER_READ),
        count_only: true,
        ...(opts.fresh ? { fresh: true } : {}),
      }),
    );
  const answers = await Promise.all(reads);
  const counts: Record<string, KindCount> = {};
  for (const k of answers.flatMap((r) => r.kinds ?? []))
    counts[k.kind] = {
      n: k.open_conflicts ?? k.groups_total ?? k.total,
      capped: k.capped === true,
      settleRole: k.settle_role ?? "",
    };
  const notListed = answers.flatMap((r) => r.not_listed ?? []);
  return {
    counts,
    hidden: notListed.filter((k) => k.cause === "role").map((k) => k.kind),
    unknown: [
      ...notListed.filter((k) => k.cause !== "role").map((k) => k.kind),
      ...answers.flatMap((r) => r.unknown_kinds ?? []),
    ],
  };
}

/** Whether `role` settles a kind whose settling role is `settleRole`. */
export function settles(role: NamespaceRole | null, settleRole: string): boolean {
  return role !== null && Object.hasOwn(RANK, settleRole) && RANK[role] >= RANK[settleRole as MinRole];
}

/** What the badge counts: the decisions of every kind `role` settles. A role that settles
 *  none counts 0. */
export function reviewBadge(work: ReviewWork, role: NamespaceRole | null): number {
  return Object.values(work.counts).reduce((n, k) => n + (settles(role, k.settleRole) ? k.n : 0), 0);
}

/** The badge's name and tooltip: the Review queue's tabs count every kind, the badge only
 *  what the caller's role settles. */
export function reviewBadgeLabel(n: number): string {
  return `${n} item${n === 1 ? "" : "s"} you can decide`;
}
