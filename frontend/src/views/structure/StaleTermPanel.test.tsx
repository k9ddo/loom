/**
 * Settings → Structure → a possibly stale term's "What changed" panel: each stale ref's
 * change, the commit as text to copy, Still accurate unavailable where the server would
 * refuse it, and the confirmation form with its waits, retry and refusals.
 */
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { OntologyEntry, OntologyRef } from "../../api/structure";
import { ApiError } from "../../lib/errors";
import { axeViolations } from "../../test/axe";
import { StaleTermPanel } from "./StaleTermPanel";

const post = vi.hoisted(() => vi.fn());
vi.mock("../../api", async (importOriginal) => ({ ...(await importOriginal<typeof import("../../api")>()), post }));

const scope = { org: "acme", namespace: "team" };
const SHA_A = "3f2a9c1e0b7d55aa11bb22cc33dd44ee55ff6677";
const SHA_B = "9b1c22e04a7f00112233445566778899aabbccdd";

/** A ref as the list serves it, current and never confirmed unless `extra` says otherwise. */
function ref(path: string, extra: Partial<OntologyRef> = {}): OntologyRef {
  return {
    ref: `acme/app:${path}`,
    declared: `0a1b2c3d4e:${path}`,
    state: "current",
    now: "",
    change: "",
    commit: "",
    signature_before: "",
    signature_now: "",
    members_before: [],
    members_now: [],
    confirmed_by: "",
    confirmed_at: null,
    confirmed_note: "",
    ...extra,
  };
}

const signature = ref("billing/customer.py#Customer.charge", {
  state: "changed",
  change: "signature",
  commit: SHA_A,
  signature_before: "def charge(self, cents: int)",
  signature_now: "def charge(self, cents: int, currency: str)",
});
const members = ref("billing/customer.py#Customer", {
  state: "changed",
  change: "members",
  commit: SHA_B,
  signature_before: "class Customer(Base):",
  signature_now: "class Customer(Base):",
  members_before: ["id: int", "email: str"],
  members_now: ["id: int", "email_address: str"],
});
const columns = ref("db/customers.sql#customers", {
  state: "changed",
  change: "columns",
  commit: SHA_B,
  signature_before: "CREATE TABLE customers",
  signature_now: "CREATE TABLE customers",
  members_before: ["id UInt64", "email String"],
  members_now: ["id UInt64", "email String", "plan LowCardinality(String)"],
});
const renamed = ref("billing/invoice.py#Invoice", {
  state: "renamed",
  now: "acme/app:billing/invoice.py#Bill",
  commit: SHA_A,
  signature_before: "class Invoice:",
  signature_now: "class Bill:",
});

/** A possibly stale accepted term with `refs`, in that order. */
function stale(refs: OntologyRef[], extra: Partial<OntologyEntry> = {}): OntologyEntry {
  return {
    kind: "entity_type",
    name: "Customer",
    status: "accepted",
    description: "",
    cardinality: "",
    created_by: "ana@acme.com",
    updated_at: "2026-11-02T10:00:00Z",
    aliases: [],
    usage_notes: "",
    code_refs: refs.map((r) => r.ref),
    code_refs_declared: refs.map((r) => r.declared),
    code_refs_hidden: 0,
    code_refs_unread: false,
    transitive: false,
    rejected: false,
    refs,
    possibly_stale: true,
    stale_hidden: false,
    ...extra,
  };
}

function open(entry: OntologyEntry, roleReason: string | null = null) {
  const props = { onConfirmed: vi.fn(), onChanged: vi.fn() };
  render(<StaleTermPanel id="panel" scope={scope} entry={entry} roleReason={roleReason} {...props} />);
  return props;
}

const still = () => screen.getByRole("button", { name: "Still accurate: Customer" });
const answered = { confirmed: true, commits: [SHA_A, SHA_B], cleared: 2, refs: [] };

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
  vi.useRealTimers();
});

describe("StaleTermPanel", () => {
  it("shows each stale ref's change: its words, its place now, its signature, members or columns before and now", () => {
    const current = ref("billing/plan.py#Plan");
    open(stale([signature, current, members, renamed, columns]));
    const list = screen.getByRole("list", { name: "Code refs to check" });
    const items = within(list).getAllByRole("listitem");
    // A current ref is not a change.
    expect(items).toHaveLength(4);
    expect(items[0]).toHaveTextContent("Changed · signature change acme/app:billing/customer.py#Customer.charge");
    expect(within(items[0]).getByText("− Before")).toBeInTheDocument();
    expect(within(items[0]).getByText("+ Now")).toBeInTheDocument();
    expect(items[0]).toHaveTextContent("def charge(self, cents: int, currency: str)");
    // Equal signatures: the members are the diff, and no ref reads as a body change.
    expect(items[1]).toHaveTextContent("Changed · member change");
    expect(items[1]).toHaveTextContent("email_address: str");
    expect(items[1]).not.toHaveTextContent("class Customer(Base):");
    expect(list).not.toHaveTextContent("body change");
    expect(items[2]).toHaveTextContent(/^Renamed acme\/app:billing\/invoice\.py#Invoice → now at/);
    expect(within(items[2]).getByText("acme/app:billing/invoice.py#Bill")).toBeInTheDocument();
    expect(items[3]).toHaveTextContent("Changed · column change acme/app:db/customers.sql#customers");
    expect(within(items[3]).getByText("plan LowCardinality(String)")).toBeInTheDocument();
    expect(items[3]).not.toHaveTextContent("CREATE TABLE customers");
  });

  // Fails if a members change is drawn as its heads alone when a rename made them differ:
  // the change kind compares heads blind to the name, so the members are what changed.
  it("shows a renamed class's member change, and its head, which differs by the name", () => {
    open(stale([{ ...members, now: "acme/app:billing/customer.py#Client", signature_now: "class Client(Base):" }]));
    const item = screen.getByRole("listitem");
    expect(item).toHaveTextContent("Changed · member change");
    expect(within(item).getAllByText("− Before")).toHaveLength(2);
    for (const line of ["class Customer(Base):", "class Client(Base):", "email: str", "email_address: str"])
      expect(within(item).getByText(line)).toBeInTheDocument();
  });

  // Fails if the commit is a tab stop with no action, or a screen reader is handed 40 hex
  // characters where 12 identify it.
  it("shows the commit as 12 characters of text, with a button that copies it whole", async () => {
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.assign(navigator, { clipboard: { writeText } });
    open(stale([signature]));
    const item = screen.getByRole("listitem");
    expect(within(item).getByText("Commit 3f2a9c1e0b7d")).toBeInTheDocument();
    expect(item.querySelector("code, [tabindex]")).toBeNull();
    await act(async () => {
      fireEvent.click(within(item).getByRole("button", { name: "Copy commit 3f2a9c1e0b7d" }));
    });
    expect(writeText).toHaveBeenCalledExactlyOnceWith(SHA_A);
  });

  it("repeats the last confirmation at the top, with its note", () => {
    const confirmedRef = ref("billing/plan.py#Plan", {
      confirmed_by: "ana@acme.com",
      confirmed_at: "2026-01-02T10:00:00Z",
      confirmed_note: "still the paying account",
    });
    const older = { ...signature, confirmed_by: "bo@acme.com", confirmed_at: "2025-12-01T10:00:00Z" };
    open(stale([older, confirmedRef]));
    expect(screen.getByText(/^Last confirmed by ana@acme\.com, .+: still the paying account$/)).toBeInTheDocument();
    expect(screen.queryByText(/bo@acme\.com/)).toBeNull();
  });

  // The server would refuse each of these: the button says why instead of reading an error.
  it.each([
    ["a missing ref", stale([signature, ref("billing/old.py", { state: "missing", commit: SHA_B })]), null],
    ["a changed ref the caller cannot read, beside a readable one", stale([signature], { stale_hidden: true }), null],
    ["only changed refs the caller cannot read", stale([], { stale_hidden: true }), null],
    ["a caller below admin", stale([signature]), "Needs admin on team. An admin of it can grant that."],
  ])("makes Still accurate unavailable for %s, with why", async (_, entry, roleReason) => {
    const { onConfirmed } = open(entry, roleReason);
    const reason =
      roleReason ??
      (entry.stale_hidden
        ? "A changed ref is in a repository you cannot read; an admin who can read it confirms it."
        : "Remove or replace code ref 2 first (Edit); its code was removed.");
    expect(still()).toHaveAttribute("aria-disabled", "true");
    expect(still()).toHaveAccessibleDescription(reason);
    await userEvent.click(still());
    expect(screen.queryByLabelText("Why it still holds (optional)")).toBeNull();
    expect(onConfirmed).not.toHaveBeenCalled();
    // A ref the caller cannot read is said in the panel too, even with none listed.
    if (entry.stale_hidden) expect(screen.getByText(reason, { selector: "p" })).toBeInTheDocument();
  });

  it("opens the form on its note, and Escape or Cancel closes it back on Still accurate", async () => {
    open(stale([signature]));
    await userEvent.click(still());
    const note = screen.getByLabelText("Why it still holds (optional)");
    expect(note).toHaveFocus();
    expect(screen.getByText("0 / 300")).toBeInTheDocument();
    await userEvent.keyboard("{Escape}");
    expect(screen.queryByLabelText("Why it still holds (optional)")).toBeNull();
    expect(still()).toHaveFocus();
    await userEvent.click(still());
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(screen.queryByLabelText("Why it still holds (optional)")).toBeNull();
    expect(still()).toHaveFocus();
  });

  it("sends every commit the panel shows as read, once each, with the note", async () => {
    post.mockResolvedValueOnce(answered);
    const { onConfirmed } = open(stale([signature, members, renamed]));
    await userEvent.click(still());
    await userEvent.type(screen.getByLabelText("Why it still holds (optional)"), "still the paying account");
    await userEvent.click(screen.getByRole("button", { name: "Confirm Customer" }));
    await waitFor(() => expect(onConfirmed).toHaveBeenCalledOnce());
    expect(post).toHaveBeenCalledExactlyOnceWith("/v1/namespace.confirm_ontology", {
      ...scope,
      kind: "entity_type",
      name: "Customer",
      seen_commits: [SHA_A, SHA_B],
      note: "still the paying account",
    });
    expect(onConfirmed.mock.calls[0][1]).toEqual(answered);
  });

  // Fails if a term with nothing left to confirm reads the list again at once: the row would
  // take the panel, and the focus on Confirm, away before the outcome is said.
  it("hands the row a term with nothing left to confirm, as it hands a confirmation", async () => {
    const nothing = { confirmed: false, commits: [], cleared: 0, refs: [] };
    post.mockResolvedValueOnce(nothing);
    const { onConfirmed, onChanged } = open(stale([signature]));
    await userEvent.click(still());
    await userEvent.click(screen.getByRole("button", { name: "Confirm Customer" }));
    await waitFor(() => expect(onConfirmed).toHaveBeenCalledOnce());
    expect(onConfirmed.mock.calls[0][1]).toEqual(nothing);
    expect(onChanged).not.toHaveBeenCalled();
  });

  // Fails if a change made after the commits read is confirmed unseen, or its refusal leaves
  // the panel showing the change the person already read.
  it("lists each change the person did not read, with the focus on it, and has the list read again", async () => {
    const message =
      "Not confirmed: acme/app:billing/customer.py#Customer changed at 0123456789ab, which is not among the commits you read; read the change and confirm again.";
    post.mockRejectedValueOnce(
      new ApiError({
        status: 409,
        code: "PRECONDITION_FAILED",
        message,
        detail: {
          reason: "ontology_changed_since_seen",
          unseen: [
            { ref: "acme/app:billing/customer.py#Customer", commit: "0123456789abcdef0123456789abcdef01234567" },
          ],
        },
      }),
    );
    const { onChanged } = open(stale([members]));
    await userEvent.click(still());
    await userEvent.click(screen.getByRole("button", { name: "Confirm Customer" }));
    const shown = await screen.findByText(message);
    expect(shown.parentElement).toHaveFocus();
    expect(shown.parentElement).toHaveTextContent("acme/app:billing/customer.py#Customer changed at 0123456789ab");
    expect(onChanged).toHaveBeenCalledExactlyOnceWith();
  });

  // Fails if a replica a release behind, during an upgrade, reads as a missing term.
  it("says a server that does not serve the confirmation yet", async () => {
    post.mockRejectedValueOnce(
      new ApiError({
        status: 404,
        code: "UNKNOWN_OP",
        message: "no operation namespace.confirm_ontology; GET /v1/operations lists them",
        detail: {},
      }),
    );
    open(stale([signature]));
    await userEvent.click(still());
    await userEvent.click(screen.getByRole("button", { name: "Confirm Customer" }));
    expect(
      await screen.findByText("This server does not support Still accurate yet; try again after its upgrade."),
    ).toBeInTheDocument();
    expect(screen.queryByText(/GET \/v1\/operations/)).toBeNull();
  });

  it("says another refusal on the form's line", async () => {
    post.mockRejectedValueOnce(
      new ApiError({ status: 403, code: "AUTH_INSUFFICIENT", message: "Needs admin on team.", detail: {} }),
    );
    open(stale([signature]));
    await userEvent.click(still());
    await userEvent.click(screen.getByRole("button", { name: "Confirm Customer" }));
    expect(await screen.findByText(/Needs admin on team\./)).toBeInTheDocument();
  });

  // Fails if a confirmation that waits on a check looks stuck, the wait's line is covered
  // or outlives the wait, or a check that holds the repository past one retry is shown as a
  // failure of the term.
  it("says a confirmation waits for a check after 2 s, tries once more after a busy answer, then says to try again", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const user = userEvent.setup({ advanceTimers: vi.advanceTimersByTime });
    const busy = () =>
      new ApiError({
        status: 503,
        code: "OVERLOADED",
        message: "Not confirmed: a check of acme/app is running; try again in 10 seconds.",
        detail: { reason: "repository_busy", retry_after_s: 10, repo: "acme/app" },
      });
    let refuse: (e: unknown) => void = () => {};
    const held = () => new Promise((_, reject) => (refuse = reject));
    post.mockImplementationOnce(held).mockImplementationOnce(held);
    open(stale([signature]));
    await user.click(still());
    await user.click(screen.getByRole("button", { name: "Confirm Customer" }));
    const status = screen.getAllByRole("status").at(-1) as HTMLElement;
    expect(status).toHaveTextContent("");
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2_000);
    });
    expect(status).toHaveTextContent("Waiting for a check of acme/app to finish…");
    await act(async () => {
      refuse(busy());
    });
    const retrying = "A check of acme/app is running; trying again in 10 s.";
    await waitFor(() => expect(status).toHaveTextContent(retrying));
    // The wait's line stays through the wait: no 2 s timer covers it.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(9_000);
    });
    expect(status).toHaveTextContent(retrying);
    expect(post).toHaveBeenCalledTimes(1);
    // The retry is sent: its line goes, and the retry waits 2 s of its own before it says so.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1_000);
    });
    expect(post).toHaveBeenCalledTimes(2);
    expect(status).toHaveTextContent("");
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2_000);
    });
    expect(status).toHaveTextContent("Waiting for a check of acme/app to finish…");
    await act(async () => {
      refuse(busy());
    });
    expect(await screen.findByText("A check of acme/app is running; try again in a few seconds.")).toBeInTheDocument();
    expect(status).toHaveTextContent("");
  });

  // Fails if a person who backs out during the wait, or closes the panel, has the term
  // confirmed anyway, with no line that says so.
  it.each([
    ["Cancel", () => userEvent.click(screen.getByRole("button", { name: "Cancel" }))],
    ["Escape", () => userEvent.keyboard("{Escape}")],
    ["closing the panel", () => cleanup()],
  ])("sends nothing more after %s during a busy answer's wait", async (_, backOut) => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    post.mockRejectedValueOnce(
      new ApiError({
        status: 503,
        code: "OVERLOADED",
        message: "Not confirmed: a check of acme/app is running; try again in 10 seconds.",
        detail: { reason: "repository_busy", retry_after_s: 10, repo: "acme/app" },
      }),
    );
    const { onConfirmed } = open(stale([signature]));
    await userEvent.click(still());
    await userEvent.click(screen.getByRole("button", { name: "Confirm Customer" }));
    await screen.findByText("A check of acme/app is running; trying again in 10 s.");
    // A request in flight cannot be called back; the wait can.
    expect(screen.getByRole("button", { name: "Cancel" })).toBeEnabled();
    await backOut();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });
    expect(post).toHaveBeenCalledOnce();
    expect(onConfirmed).not.toHaveBeenCalled();
    if (document.getElementById("panel")) {
      expect(screen.queryByLabelText("Why it still holds (optional)")).toBeNull();
      expect(still()).toHaveFocus();
    }
  });

  it("has no axe violations, with the form open", async () => {
    open(stale([signature, members, renamed]));
    await userEvent.click(still());
    expect(await axeViolations(document.getElementById("panel") as HTMLElement)).toEqual([]);
  });
});
