import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import * as api from "../../api";
import type { ErasureListRow, ErasureStatus, WhoAmI } from "../../api";
import { useStore } from "../../lib/state";
import { ErasuresPanel } from "./Erasures";

vi.mock("../../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api")>();
  return {
    ...actual,
    listErasures: vi.fn(async () => ({ rows: [] })),
    requestErasure: vi.fn(async () => ({
      erasure_id: "e2",
      status: "completed",
      steps: [],
      residue_count: 0,
      failure_reason: "",
    })),
    getErasureStatus: vi.fn(),
    listCollections: vi.fn(async () => ({ collections: [], next_cursor: null })),
    exportErasureScope: vi.fn(async () => exportOf()),
  };
});
vi.mock("../../api/speakerErasure", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/speakerErasure")>();
  return { ...actual, speakerPreview: vi.fn(), requestSpeakerErasure: vi.fn() };
});
// The Words kept out panel has its own tests; here it is the heading Details goes to.
vi.mock("./SpeakerSuppressions", async () => {
  const { createElement } = await import("react");
  return {
    WORDS_KEPT_OUT_ID: "words-kept-out",
    SpeakerSuppressions: () =>
      createElement("h3", { id: "words-kept-out", tabIndex: -1 }, "Words kept out after erasures"),
  };
});
vi.mock("../../components/ConfirmDialog", () => ({ confirmAction: vi.fn(async () => true) }));
vi.mock("../../components/Toast", () => ({ toast: vi.fn(), toastError: vi.fn(), ToastViewport: () => null }));
import { toast } from "../../components/Toast";
import { requestSpeakerErasure, speakerPreview } from "../../api/speakerErasure";
import { confirmAction } from "../../components/ConfirmDialog";
import { ApiError } from "../../lib/errors";
import { NO_NAMESPACE_PICKED } from "../../lib/namespaceRole";
import { invalidateSharedCollections } from "../../lib/collectionPlaces";

function exportOf(...cut: string[]) {
  const section = (name: string) => ({ rows: [], count: 0, truncated: cut.includes(name) });
  return {
    exported_at: "",
    counts: {},
    memory: section("memory"),
    knowledge: section("knowledge"),
    conversations: section("conversations"),
    conversation_threads: section("conversation_threads"),
    agent_events: section("agent_events"),
    audit_log: section("audit_log"),
  };
}

const ROW: ErasureListRow = {
  erasure_id: "e1",
  scope_type: "namespace",
  scope_value: "ns1",
  requester: "alice",
  status: "completed",
  requested_at: "2000-01-01 00:00:00",
  completed_at: "2000-01-01 00:00:05",
  failure_reason: "",
  steps_completed_count: 9,
  reversals_count: 0,
};

const USER_ROW: ErasureListRow = { ...ROW, scope_type: "user_id", scope_value: "dana" };
const UNREAD_HEADING = "Collections no one can read now, in this organization";

/** A user erasure's status with `left` over it: its sources-without-reader fields. */
function userStatus(left: Partial<ErasureStatus> = {}): ErasureStatus {
  return {
    found: true,
    erasure_id: "e1",
    scope_type: "user_id",
    scope_value: "dana",
    requester: "alice",
    status: "completed",
    current_step: 99,
    requested_at: "2000-01-01 00:00:00",
    completed_at: "2000-01-01 00:00:05",
    failure_reason: null,
    residue_count: 0,
    residue: {},
    verified_at: "2000-01-01 00:00:09",
    ...left,
  };
}

/** The details dialog of the one listed erasure, once its status is drawn. */
async function openDetails(row: ErasureListRow, status: ErasureStatus) {
  invalidateSharedCollections();
  vi.mocked(api.listErasures).mockResolvedValueOnce({ rows: [row] });
  vi.mocked(api.getErasureStatus).mockResolvedValueOnce(status);
  render(<ErasuresPanel />);
  fireEvent.click(await screen.findByRole("button", { name: /Details of the erasure of/ }));
  const dialog = await screen.findByRole("dialog", { name: "Erasure details" });
  await within(dialog).findByText("Left behind");
  return dialog;
}

function signIn(roles: string[], grant: "admin" | "writer" = "writer") {
  const whoami: WhoAmI = { authenticated: true, subject: "alice", org: "dev", roles };
  useStore.setState({
    identity: { org: "dev", namespace: "ns1", agent: "loom-ui" },
    whoami,
    myNamespaces: [{ namespace: "ns1", role: grant, status: "active" } as never],
  });
}

beforeEach(() => signIn(["writer"]));
afterEach(() => {
  cleanup();
  vi.clearAllMocks();
  vi.restoreAllMocks();
});

describe("ErasuresPanel", () => {
  it("shows a caller who is not admin Erase and Export unavailable, with what each needs", async () => {
    render(<ErasuresPanel />);
    expect(await screen.findByText("No erasures yet")).toBeInTheDocument();
    const erase = screen.getByRole("button", { name: "Erase data" });
    expect(erase).toHaveAttribute("aria-disabled", "true");
    expect(erase).toHaveAccessibleDescription("Needs admin on ns1. An admin of it can grant that.");
    const exp = screen.getByRole("button", { name: "Export data" });
    expect(exp).toHaveAttribute("aria-disabled", "true");
    expect(exp).toHaveAccessibleDescription("Exporting data needs a token with an admin claim.");
    await userEvent.click(erase);
    await userEvent.click(exp);
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("closes an open Erase when the role falls below admin, and erases nothing", async () => {
    signIn(["writer"], "admin");
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    expect(await screen.findByRole("dialog", { name: "Erase data" })).toBeInTheDocument();
    act(() => signIn(["writer"], "writer"));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull());
    expect(api.requestErasure).not.toHaveBeenCalled();
  });

  it("erases the current namespace for its admin, after a confirmation, and reloads the list", async () => {
    signIn(["writer"], "admin");
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    // A namespace admin is not an org admin: the namespace is the one scope to erase, and
    // the preview of a person's words the other choice.
    expect(
      within(dialog)
        .getAllByRole("radio")
        .map((r) => r.getAttribute("aria-label")),
    ).toEqual(["This namespace", "A person's words and items across sources"]);
    expect(within(dialog).getByRole("radio", { name: "This namespace" })).toBeChecked();
    expect(within(dialog).queryByRole("checkbox")).toBeNull();
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() =>
      expect(api.requestErasure).toHaveBeenCalledWith(
        "dev",
        { scope_type: "namespace", scope_value: "ns1" },
        "alice",
        expect.anything(),
      ),
    );
    await waitFor(() => expect(api.listErasures).toHaveBeenCalledTimes(2));
    expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull();
  });

  it("tells an admin by grant whose token claims less than writer what erasing needs", async () => {
    // erasure.request is authorized for the org at WRITER before the handler reads the grant.
    signIn(["viewer"], "admin");
    render(<ErasuresPanel />);
    expect(await screen.findByText("No erasures yet")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Erase data" })).toHaveAccessibleDescription(
      "Erasing data needs a token with a writer claim or above.",
    );
    await userEvent.click(screen.getByRole("button", { name: "Erase data" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(api.requestErasure).not.toHaveBeenCalled();
  });

  it("says the access is still loading before whoami is read, on Erase and Export", async () => {
    useStore.setState({ whoami: null });
    render(<ErasuresPanel />);
    expect(await screen.findByText("No erasures yet")).toBeInTheDocument();
    for (const name of ["Erase data", "Export data"])
      expect(screen.getByRole("button", { name })).toHaveAccessibleDescription("Your access is still loading.");
  });

  it("names both what a caller lacks when it is neither admin here nor holds a writer claim", async () => {
    signIn(["viewer"], "writer");
    render(<ErasuresPanel />);
    expect(await screen.findByText("No erasures yet")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Erase data" })).toHaveAccessibleDescription(
      "Erasing data needs admin on ns1 and a token with a writer claim or above.",
    );
    await userEvent.click(screen.getByRole("button", { name: "Erase data" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(api.requestErasure).not.toHaveBeenCalled();
  });

  it("tells a token scoped per namespace that erasing needs a writer claim, the server's own refusal", async () => {
    useStore.setState({
      whoami: { authenticated: true, subject: "alice", org: "dev", roles: [], namespaces: ["ns1"] },
      myNamespaces: [],
    });
    render(<ErasuresPanel />);
    expect(await screen.findByText("No erasures yet")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Erase data" })).toHaveAccessibleDescription(
      "Erasing data needs a token with a writer claim or above.",
    );
    await userEvent.click(screen.getByRole("button", { name: "Erase data" }));
    expect(api.requestErasure).not.toHaveBeenCalled();
  });

  it("offers an admin by grant the erase of the namespace, and its export unavailable", async () => {
    // Export is authorized for the org, where only a claim reaches; erase reads the grant.
    signIn(["writer"], "admin");
    render(<ErasuresPanel />);
    expect(await screen.findByRole("button", { name: "Erase data" })).not.toHaveAttribute("aria-disabled");
    expect(screen.getByRole("button", { name: "Export data" })).toHaveAccessibleDescription(
      "Exporting data needs a token with an admin claim.",
    );
  });

  it("offers a delegated admin token the export of a namespace only where it acts as admin", async () => {
    // The gate caps a delegated token's admin claim at its creator's grant: writer on ns1.
    const delegated: WhoAmI = { authenticated: true, subject: "alice", org: "dev", roles: ["ADMIN"], delegated: true };
    const mine = (token_role: "admin" | "writer") => [
      { namespace: "ns1", role: "admin", status: "active", token_role },
    ];
    useStore.setState({ whoami: delegated, myNamespaces: mine("writer") as never });
    render(<ErasuresPanel />);
    expect(await screen.findByText("No erasures yet")).toBeInTheDocument();
    const exp = screen.getByRole("button", { name: "Export data" });
    expect(exp).toHaveAttribute("aria-disabled", "true");
    expect(exp).toHaveAccessibleDescription(
      "Needs admin on ns1. This token acts as writer there: its own role, and any grant it acts within there, limit it.",
    );
    act(() => useStore.setState({ myNamespaces: mine("admin") as never }));
    expect(screen.getByRole("button", { name: "Export data" })).not.toHaveAttribute("aria-disabled");
  });

  it("opens the page that previews a person's words in place of the table, and back", async () => {
    signIn(["writer"], "admin");
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("radio", { name: "A person's words and items across sources" }));
    expect(
      within(dialog).getByText(
        "Removes one person's turns and messages from meeting transcripts, Slack threads and issue threads, and the decisions that quote them. The preview also lists the accounts matched, their change-history rows and the mirrors that keep copies; this erasure leaves those. Does not remove their memories, documents or agent conversations: 'One user id, across the org' removes what is filed under their user id, and only an erasure of its namespace removes what they wrote with their own account.",
      ),
    ).toBeInTheDocument();
    await userEvent.click(within(dialog).getByRole("button", { name: "Continue" }));
    expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull();
    const crumbs = screen.getByRole("navigation", { name: "Breadcrumb" });
    expect(crumbs).toHaveTextContent("Erasures › Erase a person's words");
    expect(screen.getByRole("heading", { name: "Erase a person's words" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Erase data" })).toBeNull();
    expect(api.requestErasure).not.toHaveBeenCalled();
    await userEvent.click(within(crumbs).getByRole("button", { name: "Erasures" }));
    expect(await screen.findByRole("button", { name: "Erase data" })).toBeInTheDocument();
  });

  it("offers no preview of a person's words to a caller who may not erase", async () => {
    signIn(["writer"], "writer");
    render(<ErasuresPanel />);
    expect(await screen.findByRole("button", { name: "Erase data" })).toHaveAttribute("aria-disabled", "true");
  });

  it("lets an org admin erase one user, and refuses a user id that names no one", async () => {
    signIn(["org_admin"]);
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("radio", { name: "One user id, across the org" }));
    const field = within(dialog).getByLabelText("User id");
    await userEvent.type(field, "-");
    expect(within(dialog).getByText("Name one user")).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Erase" })).toBeDisabled();
    await userEvent.clear(field);
    await userEvent.type(field, "bob");
    // Every erasure deletes: no option asks for less.
    expect(within(dialog).queryByRole("checkbox")).toBeNull();
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() =>
      expect(api.requestErasure).toHaveBeenCalledWith(
        "dev",
        { scope_type: "user_id", scope_value: "bob" },
        "alice",
        expect.anything(),
      ),
    );
  });

  it("with no namespace picked tells only a token that may erase to pick one", async () => {
    for (const [roles, reason] of [
      [["viewer"], "Erasing data needs a token with a writer claim or above."],
      [["writer"], NO_NAMESPACE_PICKED],
    ] as const) {
      signIn([...roles]);
      useStore.setState({ identity: { org: "dev", namespace: "", agent: "loom-ui" } });
      render(<ErasuresPanel />);
      expect(await screen.findByRole("button", { name: "Erase data" })).toHaveAccessibleDescription(reason);
      cleanup();
    }
  });

  it("with no namespace picked says an org admin's erasure spans the org, and erases that user", async () => {
    signIn(["org_admin"]);
    useStore.setState({ identity: { org: "dev", namespace: "", agent: "loom-ui" } });
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    // One user is the only scope to erase, chosen first; and what it leaves is said.
    expect(within(dialog).getByRole("radio", { name: "One user id, across the org" })).toBeChecked();
    expect(within(dialog).queryByRole("radio", { name: "This namespace" })).toBeNull();
    expect(
      within(dialog).getByText(
        /What a person wrote with their own account is filed under another user id and stays: only an erasure of its namespace removes it\. Their words in meetings and Slack threads stay too: 'A person's words and items across sources' removes those\./,
      ),
    ).toBeInTheDocument();
    await userEvent.type(within(dialog).getByLabelText("User id"), "bob");
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    expect(confirmAction).toHaveBeenCalledWith(
      expect.objectContaining({
        title: "Erase everything filed under user id bob across the org?",
        message:
          "Every row filed under this user id is deleted, in every table and external backend. What people wrote under their own accounts stays. Nothing can be restored.",
      }),
    );
    await waitFor(() =>
      expect(api.requestErasure).toHaveBeenCalledWith(
        "dev",
        { scope_type: "user_id", scope_value: "bob" },
        "alice",
        expect.anything(),
      ),
    );
  });

  it("shows an open Erase the one scope left when the namespace empties", async () => {
    signIn(["org_admin"]);
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    expect(within(await screen.findByRole("dialog", { name: "Erase data" })).getByRole("radiogroup")).toBeVisible();
    // A Back to the address with no namespace picked.
    act(() => useStore.setState({ identity: { org: "dev", namespace: "", agent: "loom-ui" } }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await waitFor(() => expect(within(dialog).queryByRole("radio", { name: "This namespace" })).toBeNull());
    expect(within(dialog).getByRole("radio", { name: "One user id, across the org" })).toBeChecked();
    expect(within(dialog).getByLabelText("User id")).toBeInTheDocument();
    expect(within(dialog).queryByText("Namespace")).toBeNull();
  });

  it("shows a running erasure's own scope when the namespace empties, and names it in the refusal", async () => {
    signIn(["org_admin"]);
    let refuse: (e: unknown) => void = () => undefined;
    vi.mocked(api.requestErasure).mockImplementationOnce(() => new Promise((_, reject) => (refuse = reject)));
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled());
    // A Back to the address with no namespace picked, while the namespace's erasure runs:
    // the same dialog, still busy, still showing the scope it sent.
    act(() => useStore.setState({ identity: { org: "dev", namespace: "", agent: "loom-ui" } }));
    expect(screen.getByRole("dialog", { name: "Erase data" })).toBe(dialog);
    expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled();
    expect(within(dialog).getByText("This namespace")).toBeInTheDocument();
    expect(within(dialog).getByText("ns1")).toBeInTheDocument();
    expect(within(dialog).queryByLabelText("User id")).toBeNull();
    act(() => refuse(new ApiError({ status: 409, message: "erasure refused", requestId: "r-2" })));
    // Idle, it shows the scope still offered, and the refusal says which scope it was for.
    const alert = await within(dialog).findByRole("alert");
    expect(alert).toHaveTextContent(/^Couldn't erase namespace ns1: .*erasure refused/);
    expect(within(dialog).getByText("One user id, across the org")).toBeInTheDocument();
    expect(within(dialog).queryByText("ns1")).toBeNull();
    expect(api.requestErasure).toHaveBeenCalledTimes(1);
  });

  it("keeps a namespace admin's running erasure open when the gate closes, and shows its refusal", async () => {
    signIn(["writer"], "admin");
    let refuse: (e: unknown) => void = () => undefined;
    vi.mocked(api.requestErasure).mockImplementationOnce(() => new Promise((_, reject) => (refuse = reject)));
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled());
    // A Back to no namespace leaves this token no scope: Erase's gate now has a reason.
    act(() => useStore.setState({ identity: { org: "dev", namespace: "", agent: "loom-ui" } }));
    // (Behind the open dialog, so hidden to the accessibility tree.)
    expect(screen.getByRole("button", { name: "Erase data", hidden: true })).toHaveAttribute("aria-disabled", "true");
    expect(screen.getByRole("dialog", { name: "Erase data" })).toBe(dialog);
    expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled();
    expect(within(dialog).getByText("ns1")).toBeInTheDocument();
    act(() => refuse(new ApiError({ status: 409, message: "erasure refused", requestId: "r-3" })));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(/^Couldn't erase namespace ns1: /);
    expect(api.requestErasure).toHaveBeenCalledTimes(1);
  });

  it("keeps a refusal that lands below the gate in its dialog, with Erase disabled", async () => {
    signIn(["org_admin"]);
    let refuse: (e: unknown) => void = () => undefined;
    vi.mocked(api.requestErasure).mockImplementationOnce(() => new Promise((_, reject) => (refuse = reject)));
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("radio", { name: "One user id, across the org" }));
    await userEvent.type(within(dialog).getByLabelText("User id"), "bob");
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled());
    // whoami drops org_admin while the request runs: no scope is left to erase.
    act(() => signIn(["writer"]));
    act(() => refuse(new ApiError({ status: 403, message: "not org admin", requestId: "r-4" })));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(/^Couldn't erase user id bob across the org: /);
    const erase = within(dialog).getByRole("button", { name: "Erase" });
    expect(erase).toBeDisabled();
    await userEvent.click(erase);
    expect(api.requestErasure).toHaveBeenCalledTimes(1);
  });

  it("dismisses an open confirm when the gate closes its dialog, and erases nothing", async () => {
    signIn(["writer"], "admin");
    let asked: AbortSignal | undefined;
    vi.mocked(confirmAction).mockImplementationOnce(
      (opts) =>
        new Promise((resolve) => {
          asked = opts.signal;
          opts.signal?.addEventListener("abort", () => resolve(false));
        }),
    );
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(confirmAction).toHaveBeenCalledTimes(1));
    // A Back while the confirm is open: the gate closes the dialog, which dismisses it.
    act(() => useStore.setState({ identity: { org: "dev", namespace: "", agent: "loom-ui" } }));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull());
    expect(asked?.aborted).toBe(true);
    await act(() => new Promise((r) => setTimeout(r, 0)));
    expect(api.requestErasure).not.toHaveBeenCalled();
  });

  it("holds a running erasure's scope and user, and starts no second one", async () => {
    signIn(["org_admin"]);
    vi.mocked(api.requestErasure).mockImplementationOnce(() => new Promise(() => undefined));
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("radio", { name: "One user id, across the org" }));
    await userEvent.type(within(dialog).getByLabelText("User id"), "bob");
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled());
    for (const radio of within(dialog).getAllByRole("radio")) expect(radio).toBeDisabled();
    expect(within(dialog).getByLabelText("User id")).toBeDisabled();
    expect(within(dialog).getByLabelText("User id")).toHaveValue("bob");
    const erase = within(dialog).getByRole("button", { name: "Erase" });
    expect(erase).toBeDisabled();
    await userEvent.click(erase);
    expect(api.requestErasure).toHaveBeenCalledTimes(1);
  });

  it("exports the scope as a JSON file and says which sections were cut", async () => {
    signIn(["admin"]);
    const createUrl = vi.spyOn(URL, "createObjectURL").mockReturnValue("blob:x");
    vi.spyOn(URL, "revokeObjectURL").mockImplementation(() => {});
    vi.mocked(api.exportErasureScope).mockResolvedValueOnce(exportOf("memory", "conversation_threads"));
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Export data" }));
    const dialog = await screen.findByRole("dialog", { name: "Export data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Download" }));
    await waitFor(() =>
      expect(api.exportErasureScope).toHaveBeenCalledWith(
        "dev",
        { scope_type: "namespace", scope_value: "ns1" },
        "alice",
        10_000,
        expect.anything(),
      ),
    );
    expect(createUrl).toHaveBeenCalledTimes(1);
    expect(toast).toHaveBeenCalledWith("The export stopped at its limit in memory, conversation threads", "info");
  });

  it("exports one user's data for an org admin", async () => {
    signIn(["org_admin"]);
    vi.spyOn(URL, "createObjectURL").mockReturnValue("blob:x");
    vi.spyOn(URL, "revokeObjectURL").mockImplementation(() => {});
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Export data" }));
    const dialog = await screen.findByRole("dialog", { name: "Export data" });
    await userEvent.click(within(dialog).getByRole("radio", { name: "One user id, across the org" }));
    await userEvent.type(within(dialog).getByLabelText("User id"), "bob");
    await userEvent.click(within(dialog).getByRole("button", { name: "Download" }));
    await waitFor(() =>
      expect(api.exportErasureScope).toHaveBeenCalledWith(
        "dev",
        { scope_type: "user_id", scope_value: "bob" },
        "alice",
        10_000,
        expect.anything(),
      ),
    );
    expect(toast).not.toHaveBeenCalled();
  });

  it("holds the dialog open while the erasure runs", async () => {
    signIn(["writer"], "admin");
    let finish: (v: Awaited<ReturnType<typeof api.requestErasure>>) => void = () => {};
    vi.mocked(api.requestErasure).mockImplementationOnce(() => new Promise((resolve) => (finish = resolve)));
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled());
    await userEvent.keyboard("{Escape}");
    expect(screen.getByRole("dialog", { name: "Erase data" })).toBeInTheDocument();
    finish({ erasure_id: "e2", status: "completed", steps: [], residue_count: 0, failure_reason: "" });
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull());
  });

  it.each([
    ["a network failure", new TypeError("Failed to fetch")],
    ["a Loom 5xx", new ApiError({ status: 500, code: "INTERNAL", message: "boom" })],
  ])("closes the erase dialog after %s, the saga perhaps registered", async (_name, err) => {
    signIn(["writer"], "admin");
    vi.mocked(api.requestErasure).mockRejectedValueOnce(err);
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull());
    expect(toast).toHaveBeenCalledWith(
      "The erasure may still be running; it shows below as in progress until it ends",
      "info",
    );
  });

  it.each([
    ["completed", "", "Erasure completed", "ok"],
    ["failed", "memory.tombstone: TIMEOUT", "Erasure failed: memory.tombstone: TIMEOUT", "error"],
    // The request's run stepped aside for another run of the saga that is still working.
    ["in_progress", "", "The erasure may still be running; it shows below as in progress until it ends", "info"],
  ] as const)("toasts an erasure answered %s", async (status, reason, text, kind) => {
    signIn(["writer"], "admin");
    vi.mocked(api.requestErasure).mockResolvedValueOnce({
      erasure_id: "e2",
      status,
      steps: [],
      residue_count: 0,
      failure_reason: reason,
    });
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull());
    expect(toast).toHaveBeenCalledWith(text, kind);
  });

  it("toasts the memories a user erasure did not reach: those the person wrote under their own account", async () => {
    signIn(["org_admin"]);
    vi.mocked(api.requestErasure).mockResolvedValueOnce({
      erasure_id: "e2",
      status: "completed",
      steps: [],
      residue_count: 0,
      failure_reason: "",
      memories_written_left: [
        { namespace: "team-x", memories: 2 },
        { namespace: "team-y", memories: 1 },
      ],
      memories_written_left_truncated: true,
    });
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("radio", { name: "One user id, across the org" }));
    await userEvent.type(within(dialog).getByLabelText("User id"), "bob");
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull());
    expect(toast).toHaveBeenCalledWith(
      "Erasure completed. Not erased: 3 memories bob wrote under their own account, filed under another user id, usually '-' (team-x 2, team-y 1, and more namespaces); a namespace erasure removes them.",
      "info",
    );
  });

  it("toasts that a user erasure could not count what the person wrote under their own account", async () => {
    signIn(["org_admin"]);
    vi.mocked(api.requestErasure).mockResolvedValueOnce({
      erasure_id: "e2",
      status: "completed",
      steps: [],
      residue_count: 0,
      failure_reason: "",
      memories_written_left: null,
    });
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("radio", { name: "One user id, across the org" }));
    await userEvent.type(within(dialog).getByLabelText("User id"), "bob");
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull());
    expect(toast).toHaveBeenCalledWith(
      "Erasure completed. Couldn't count the memories this person wrote under their own account: open its details in a moment.",
      "info",
    );
  });

  it("keeps a refused erase in its dialog, and closes on no answer, the saga perhaps still running", async () => {
    signIn(["writer"], "admin");
    vi.mocked(api.requestErasure).mockRejectedValueOnce(new ApiError({ status: 403, message: "not admin" }));
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    let dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    expect(await within(dialog).findByRole("alert")).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Erase" })).toBeEnabled();
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));

    vi.mocked(api.requestErasure).mockRejectedValueOnce(new ApiError({ status: 504, message: "Gateway Timeout" }));
    await userEvent.click(screen.getByRole("button", { name: "Erase data" }));
    dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull());
    expect(toast).toHaveBeenCalledWith(
      "The erasure may still be running; it shows below as in progress until it ends",
      "info",
    );
  });

  it("says a running saga was not checked yet", async () => {
    vi.mocked(api.listErasures).mockResolvedValueOnce({ rows: [ROW] });
    vi.mocked(api.getErasureStatus).mockResolvedValueOnce({
      found: true,
      erasure_id: "e1",
      scope_type: "namespace",
      scope_value: "ns1",
      requester: "alice",
      status: "in_progress",
      current_step: 2,
      requested_at: "2000-01-01 00:00:00",
      completed_at: null,
      failure_reason: null,
      residue_count: 0,
      residue: {},
      verified_at: null,
    });
    render(<ErasuresPanel />);
    fireEvent.click(await screen.findByRole("button", { name: /Details of the erasure of namespace ns1 requested/ }));
    const dialog = await screen.findByRole("dialog", { name: "Erasure details" });
    expect(await within(dialog).findByText("Not checked yet")).toBeInTheDocument();
  });

  it("shows a saga's status and what it left behind", async () => {
    vi.mocked(api.listErasures).mockResolvedValueOnce({ rows: [ROW] });
    vi.mocked(api.getErasureStatus).mockResolvedValueOnce({
      found: true,
      erasure_id: "e1",
      scope_type: "namespace",
      scope_value: "ns1",
      requester: "alice",
      status: "failed",
      current_step: 3,
      requested_at: "2000-01-01 00:00:00",
      completed_at: null,
      failure_reason: "residue in loom.memory",
      residue_count: 2,
      residue: { "loom.memory": 2, "loom.chunks": 0 },
      verified_at: "2000-01-01 00:00:09",
    });
    render(<ErasuresPanel />);
    fireEvent.click(await screen.findByRole("button", { name: /Details of the erasure of namespace ns1/ }));
    const dialog = await screen.findByRole("dialog", { name: "Erasure details" });
    expect(await within(dialog).findByText("residue in loom.memory")).toBeInTheDocument();
    expect(within(dialog).getByText("loom.memory: 2")).toBeInTheDocument();
    expect(within(dialog).queryByText(/loom.chunks/)).toBeNull();
    expect(api.getErasureStatus).toHaveBeenCalledWith("e1", expect.anything());
  });

  // Fails when the stores an erasure reached show their census keys rather than their
  // labels, or when the noncurrent-version reason is cut.
  it("names what an erasure left and every store it reached by label", async () => {
    const reason =
      "Erased originals stay as earlier versions in the document bucket, which has no noncurrent-version expiry.";
    vi.mocked(api.listErasures).mockResolvedValueOnce({ rows: [ROW] });
    vi.mocked(api.getErasureStatus).mockResolvedValueOnce({
      found: true,
      erasure_id: "e1",
      scope_type: "namespace",
      scope_value: "ns1",
      requester: "alice",
      status: "failed",
      current_step: 3,
      requested_at: "2000-01-01 00:00:00",
      completed_at: "2000-01-01 00:00:09",
      failure_reason: reason,
      residue_count: 1,
      residue: { "objects.noncurrent_versions": 1 },
      verified_at: "2000-01-01 00:00:09",
      copies_reached: [
        { store: "loom.knowledge_chunks", label: "Knowledge chunks", residue: 0, step: "documents.tombstone" },
        {
          store: "objects.noncurrent_versions",
          label: "Earlier versions of document files",
          residue: 1,
          note: "no_noncurrent_expiry",
        },
        {
          store: "process_caches",
          label: "Server caches",
          residue: 0,
          gone_by: "2000-01-01T00:05:09.000Z",
          note: "ttl",
        },
      ],
    });
    render(<ErasuresPanel />);
    fireEvent.click(await screen.findByRole("button", { name: /Details of the erasure of namespace ns1/ }));
    const dialog = await screen.findByRole("dialog", { name: "Erasure details" });
    expect(await within(dialog).findByText(reason)).toBeInTheDocument();
    expect(within(dialog).getByText("Earlier versions of document files: 1")).toBeInTheDocument();
    expect(
      within(dialog).getByText("Earlier versions of document files: 1 · no noncurrent expiry"),
    ).toBeInTheDocument();
    expect(within(dialog).getByText(/^Server caches: 0 · gone by .* · expire by time$/)).toBeInTheDocument();
    expect(within(dialog).getByText("1 more store with nothing left")).toBeInTheDocument();
    expect(within(dialog).getByText("Knowledge chunks: 0", { exact: true })).toBeInTheDocument();
    expect(within(dialog).queryByText(/objects\.noncurrent_versions|loom\.knowledge_chunks/)).toBeNull();
  });

  // Fails when a scope shows its raw ledger value (`namespace_list={"namespaces": …}`,
  // `user_id=dana`), when a long list fills the row, or when the list's external flag is
  // not said in words; the details dialog names every namespace.
  it("names each erasure's scope in words", async () => {
    const list = (names: string[], external?: boolean) =>
      JSON.stringify(external === undefined ? names : { namespaces: names, external });
    vi.mocked(api.listErasures).mockResolvedValueOnce({
      rows: [
        { ...ROW, erasure_id: "a", scope_type: "namespace_list", scope_value: list(["team-y", "quinn-team"], true) },
        { ...ROW, erasure_id: "b", scope_type: "namespace_list", scope_value: list(["a1", "a2", "a3", "a4", "a5"]) },
        { ...ROW, erasure_id: "c", scope_type: "namespace_list", scope_value: list(["solo"], false) },
        { ...USER_ROW, erasure_id: "d" },
        { ...ROW, erasure_id: "e" },
        {
          ...ROW,
          erasure_id: "f",
          scope_type: "session",
          scope_value: JSON.stringify({ namespace: "ns1", session_id: "s-9" }),
        },
      ],
    });
    render(<ErasuresPanel />);
    const table = await screen.findByRole("table", { name: "Erasures" });
    await within(table).findByText("2 namespaces: team-y, quinn-team");
    expect(within(table).getByText("5 namespaces: a1, a2, a3 and 2 more")).toBeInTheDocument();
    expect(within(table).getByText("1 namespace: solo")).toBeInTheDocument();
    expect(within(table).getAllByText("External systems erased too")).toHaveLength(2);
    expect(within(table).getByText("External systems left out")).toBeInTheDocument();
    expect(within(table).getByText("User id dana")).toBeInTheDocument();
    expect(within(table).getByText("Namespace ns1")).toBeInTheDocument();
    expect(within(table).getByText("Session s-9 in ns1")).toBeInTheDocument();
    expect(within(table).queryByText(/[{=]/)).toBeNull();
    expect(screen.getByRole("button", { name: /Details of the erasure of 5 namespaces: a1, a2, a3 and 2 more/ }));

    vi.mocked(api.getErasureStatus).mockResolvedValueOnce({
      ...userStatus(),
      scope_type: "namespace_list",
      scope_value: list(["a1", "a2", "a3", "a4", "a5"]),
    });
    fireEvent.click(screen.getByRole("button", { name: /Details of the erasure of 5 namespaces/ }));
    const dialog = await screen.findByRole("dialog", { name: "Erasure details" });
    expect(await within(dialog).findByText("5 namespaces: a1, a2, a3, a4, a5")).toBeInTheDocument();
  });

  it.each(["failed", "completed"] as const)(
    "shows unavailable counts for a terminal %s receipt without evidence",
    async (status) => {
      vi.mocked(api.listErasures).mockResolvedValueOnce({ rows: [ROW] });
      vi.mocked(api.getErasureStatus).mockResolvedValueOnce({
        found: true,
        erasure_id: "e1",
        scope_type: "namespace",
        scope_value: "ns1",
        requester: "alice",
        status,
        current_step: 3,
        requested_at: "2000-01-01 00:00:00",
        completed_at: "2000-01-01 00:00:09",
        failure_reason: status === "failed" ? "ERASURE_FAILED" : null,
        residue_count: 0,
        residue: {},
        verified_at: null,
      });
      render(<ErasuresPanel />);
      fireEvent.click(await screen.findByRole("button", { name: /Details of the erasure of namespace ns1/ }));
      const dialog = await screen.findByRole("dialog", { name: "Erasure details" });
      expect(await within(dialog).findByText("Counts unavailable")).toBeInTheDocument();
      expect(within(dialog).queryByText("Nothing")).toBeNull();
      expect(within(dialog).queryByText("Verified")).toBeNull();
      expect(within(dialog).queryByText("Not checked yet")).toBeNull();
    },
  );

  it("names each source under the present-state heading", async () => {
    const dialog = await openDetails(
      USER_ROW,
      userStatus({
        sources_without_reader: [
          { namespace: "col-plans", name: "design-decks", kind: "gdrive" },
          { namespace: "col-plans", name: "tickets", kind: "mcp" },
        ],
        sources_without_reader_truncated: true,
      }),
    );
    const section = within(dialog).getByRole("region", { name: UNREAD_HEADING });
    const lines = within(section)
      .getAllByRole("listitem")
      .map((li) => li.textContent);
    expect(lines).toEqual(["col-plans: design-decks (Google Drive)", "col-plans: tickets (worker source)"]);
    expect(within(section).getByText("More sources than are listed here.")).toBeInTheDocument();
    expect(
      within(section).getByText(
        "Nothing was retired: each source keeps syncing. Erase the collection, or ask a platform administrator to grant a reader.",
      ),
    ).toBeInTheDocument();
  });

  it("links a collection only for a viewer who reaches it", async () => {
    vi.mocked(api.listCollections).mockResolvedValueOnce({
      collections: [{ namespace: "col-plans", parent: "", personal: false, role: "viewer", title: "Plans" }],
      next_cursor: null,
    });
    const navigate = vi.fn();
    const real = useStore.getState().navigate;
    useStore.setState({ navigate });
    try {
      const dialog = await openDetails(
        USER_ROW,
        userStatus({
          sources_without_reader: [
            { namespace: "col-plans", name: "design-decks", kind: "gdrive" },
            { namespace: "col-hidden", name: "wiki", kind: "notion" },
          ],
        }),
      );
      const section = within(dialog).getByRole("region", { name: UNREAD_HEADING });
      await userEvent.click(await within(section).findByRole("button", { name: "Plans" }));
      expect(navigate).toHaveBeenCalledWith("knowledge", { query: { collection: "col-plans" } });
      // The other is a name the viewer cannot open: text, never a link.
      expect(within(section).getByText(/col-hidden/)).toBeInTheDocument();
      expect(within(section).getAllByRole("button")).toHaveLength(1);
      expect(within(section).queryByText("More sources than are listed here.")).toBeNull();
    } finally {
      useStore.setState({ navigate: real });
    }
  });

  it("says the list could not be read", async () => {
    const dialog = await openDetails(USER_ROW, userStatus({ sources_without_reader: null }));
    const section = within(dialog).getByRole("region", { name: UNREAD_HEADING });
    expect(within(section).getByText("Could not be read. Open the details again in a moment.")).toBeInTheDocument();
    expect(within(section).queryByText(/Nothing was retired/)).toBeNull();
    expect(api.listCollections).not.toHaveBeenCalled();
  });

  it("says the rest were not examined when no examined source is without a reader", async () => {
    // More sources than one read examines: an empty list is not "none" for the whole org.
    const dialog = await openDetails(
      USER_ROW,
      userStatus({ sources_without_reader: [], sources_without_reader_truncated: true }),
    );
    const section = within(dialog).getByRole("region", { name: UNREAD_HEADING });
    expect(
      within(section).getByText("None of the first 1,000 sources is in such a collection. The rest were not examined."),
    ).toBeInTheDocument();
    expect(within(section).queryByText(/Nothing was retired/)).toBeNull();
    expect(api.listCollections).not.toHaveBeenCalled();
  });

  it.each([
    ["an empty list", USER_ROW, userStatus({ sources_without_reader: [], sources_without_reader_truncated: false })],
    ["an older server", USER_ROW, userStatus()],
    [
      "another scope",
      ROW,
      userStatus({
        scope_type: "namespace",
        scope_value: "ns1",
        sources_without_reader: [{ namespace: "col-plans", name: "design-decks", kind: "gdrive" }],
      }),
    ],
  ])("shows no section for %s", async (_case, row, status) => {
    const dialog = await openDetails(row, status);
    expect(within(dialog).queryByText(UNREAD_HEADING)).toBeNull();
    expect(within(dialog).queryByText(/Nothing was retired/)).toBeNull();
    expect(api.listCollections).not.toHaveBeenCalled();
  });

  it.each([
    [
      "counts the memories the person wrote under their own account",
      [{ namespace: "team-x", memories: 1 }],
      "1 memory dana wrote under their own account, filed under another user id, usually '-' (team-x 1); a namespace erasure removes them",
    ],
    [
      "says the count could not be read",
      null,
      "Couldn't count the memories this person wrote under their own account. Open the details again in a moment.",
    ],
  ])("in a user erasure's Not erased row %s", async (_case, left, text) => {
    const dialog = await openDetails(USER_ROW, userStatus({ memories_written_left: left }));
    expect(within(dialog).getByText("Not erased")).toBeInTheDocument();
    expect(within(dialog).getByText(text)).toBeInTheDocument();
    // What is left behind speaks of the scope only, never "Nothing" beside what stays.
    expect(within(dialog).getByText("Nothing filed under this user id")).toBeInTheDocument();
    expect(within(dialog).queryByText("Nothing")).toBeNull();
  });

  it.each([
    ["none left", USER_ROW, userStatus({ memories_written_left: [] })],
    ["an answer without the count", USER_ROW, userStatus()],
    ["another scope", ROW, userStatus({ scope_type: "namespace", scope_value: "ns1", memories_written_left: null })],
  ])("shows no Not erased row for %s", async (_case, row, status) => {
    const dialog = await openDetails(row, status);
    expect(within(dialog).queryByText("Not erased")).toBeNull();
  });

  it("badges an erasure a legal hold keeps documents of, and links the hold from what it left", async () => {
    const waiting = [{ hold_id: "H-7", namespace: "ns1", documents: 1, turns: 0 }];
    const navigate = vi.fn();
    useStore.setState({ navigate } as never);
    const dialog = await openDetails(
      { ...ROW, held_skipped: 1, waiting_on_holds: waiting },
      userStatus({ scope_type: "namespace", scope_value: "ns1", held_skipped: 1, waiting_on_holds: waiting }),
    );
    expect(screen.getAllByText("1 on legal hold").length).toBeGreaterThanOrEqual(2);
    expect(within(dialog).getByText(/Nothing outside legal holds/)).toBeInTheDocument();
    expect(within(dialog).getByText(/1 document waits on/)).toBeInTheDocument();
    fireEvent.click(within(dialog).getByRole("button", { name: "Open legal hold H-7 in ns1" }));
    expect(navigate).toHaveBeenCalledWith("admin:legal_holds", { query: { hold: "H-7", hold_ns: "ns1" } });
  });

  it("says what it counts when the scope reaches namespaces whose holds the caller can't read", async () => {
    invalidateSharedCollections();
    vi.mocked(api.listErasures).mockResolvedValueOnce({ rows: [USER_ROW] });
    vi.mocked(api.getErasureStatus).mockResolvedValueOnce(userStatus({ holds_partial: true }));
    render(<ErasuresPanel />);
    fireEvent.click(await screen.findByRole("button", { name: /Details of the erasure of/ }));
    const dialog = await screen.findByRole("dialog", { name: "Erasure details" });
    expect(await within(dialog).findByText("Left behind, in namespaces you can read")).toBeInTheDocument();
    expect(within(dialog).getByText("Nothing filed under this user id")).toBeInTheDocument();
    expect(screen.queryByText(/on legal hold/)).toBeNull();
  });

  describe("speaker erasures", () => {
    const scope = JSON.stringify({
      namespaces: ["ns1"],
      identifiers: { emails: 2, slack_user_ids: 0, speaker_names: 1 },
    });
    const SPEAKER_ROW: ErasureListRow = {
      ...ROW,
      scope_type: "speaker",
      scope_value: scope,
      requester: "person:abc",
      reference: "PRIV-4411",
      documents_rewritten: 22,
      turns_removed: 312,
      decisions_purged: 9,
    };

    it("lists a speaker erasure by its identifiers, reference and counts, and its requester hashed", async () => {
      vi.mocked(api.listErasures).mockResolvedValueOnce({ rows: [SPEAKER_ROW] });
      render(<ErasuresPanel />);
      expect(await screen.findByText("Speaker · a person (2 emails, 1 name)")).toBeInTheDocument();
      expect(screen.getByText("22 documents, 312 turns, 9 decisions")).toBeInTheDocument();
      expect(screen.getByText("PRIV-4411")).toBeInTheDocument();
      expect(screen.getAllByText("the person (hashed)").length).toBeGreaterThan(0);
      expect(screen.queryByText(/person:abc/)).toBeNull();
    });

    it("finds the speaker erasures of one email for an admin", async () => {
      signIn(["writer"], "admin");
      render(<ErasuresPanel />);
      const field = await screen.findByRole("textbox", { name: "Find by email" });
      expect(field).toHaveAccessibleDescription("Loom matches the email's hash; it does not store the email.");
      await userEvent.type(field, "ana@acme.com");
      await userEvent.click(screen.getByRole("button", { name: "Find" }));
      await waitFor(() =>
        expect(api.listErasures).toHaveBeenLastCalledWith(
          { org: "dev" },
          expect.objectContaining({ personEmail: "ana@acme.com" }),
        ),
      );
      expect(await screen.findByText("No speaker erasure of this email")).toBeInTheDocument();
    });

    it("shows no rows for an email a replica a release behind could not filter by", async () => {
      signIn(["writer"], "admin");
      render(<ErasuresPanel />);
      await screen.findByText("No erasures yet");
      vi.mocked(api.listErasures).mockRejectedValueOnce(new Error(api.BY_EMAIL_NOT_READY));
      await userEvent.type(screen.getByRole("textbox", { name: "Find by email" }), "ana@acme.com");
      await userEvent.click(screen.getByRole("button", { name: "Find" }));
      expect(
        await screen.findByText(/Not every Loom replica can find erasures by email yet; retry in a minute/),
      ).toBeInTheDocument();
      expect(screen.queryByRole("button", { name: /Details of the erasure of/ })).toBeNull();
    });

    it("details a speaker erasure's counts", async () => {
      const dialog = await openDetails(SPEAKER_ROW, {
        ...userStatus(),
        scope_type: "speaker",
        scope_value: scope,
        requester: "human:dana@acme.com",
        reference: "PRIV-4411",
        documents_rewritten: 22,
        turns_removed: 312,
        titles_rewritten: 3,
        titles_kept: 1,
        decisions_purged: 9,
        decisions_outside_scope: 2,
        found_after_preview: 1,
        name_only_not_erased: 2,
        deleted_documents_purged: 2,
      });
      expect(within(dialog).getByText("Speaker · a person (2 emails, 1 name)")).toBeInTheDocument();
      expect(
        within(dialog).getByText(
          "22 documents rewritten · 312 turns removed · 3 titles rewritten · 9 decisions deleted",
        ),
      ).toBeInTheDocument();
      expect(within(dialog).getByText("Deleted documents purged")).toBeInTheDocument();
      expect(within(dialog).getByText(/2 decisions that quote this person are in namespaces/)).toBeInTheDocument();
      // A writer does not see the Words kept out panel, so Details does not link to it.
      expect(within(dialog).queryByRole("button", { name: "Words kept out" })).toBeNull();
    });

    // Fails when a receipt field a person erasure answers is not shown, or a mirror's count
    // shows for a reader the server answered none.
    it("details a speaker erasure's receipt past its counts", async () => {
      const dialog = await openDetails(SPEAKER_ROW, {
        ...userStatus(),
        scope_type: "speaker",
        scope_value: scope,
        copies_purged: 2,
        already_removed: 1,
        left_out: 3,
        code_rows_stripped: 4,
        matched_ids: [
          { kind: "github", id_sha256: "b".repeat(64), step: "supplied" },
          { kind: "slack", id_sha256: "c".repeat(64), step: "email" },
        ],
        mirror_lines: [
          { code: "acl-0123456789abcdef0123abcd", choice: "include", count: null },
          { code: "acl-fedcba9876543210fedcabcd", choice: "leave", count: null },
        ],
        upstream_holders: ["github"],
        held_outside: ["owner_raw_copy", "caller_kept_results"],
        unattributed: "The person's words inside a message are not erased.",
        scope_sentence: "This erasure covers the namespaces its preview searched.",
      });
      expect(
        within(dialog).getByText("2 erased from older versions · 1 already removed everywhere · 3 left out"),
      ).toBeInTheDocument();
      expect(within(dialog).getByText(/^4 rows without their text/)).toBeInTheDocument();
      expect(within(dialog).getByText("Mirror acl-0123456789abcdef0123abcd")).toBeInTheDocument();
      expect(within(dialog).getByText("included")).toBeInTheDocument();
      expect(within(dialog).getByText("left")).toBeInTheDocument();
      expect(
        within(dialog).getByText(
          "Loom holds no record of these: a table source owner's raw copy, results callers kept",
        ),
      ).toBeInTheDocument();
      expect(within(dialog).getByText("The person's words inside a message are not erased.")).toBeInTheDocument();
      expect(within(dialog).getByText("This erasure covers the namespaces its preview searched.")).toBeInTheDocument();
    });

    it("takes a namespace admin from a speaker erasure's Details to the words it keeps out", async () => {
      signIn(["writer"], "admin");
      const dialog = await openDetails(SPEAKER_ROW, { ...userStatus(), scope_type: "speaker", scope_value: scope });
      await userEvent.click(within(dialog).getByRole("button", { name: "Words kept out" }));
      await waitFor(() => expect(screen.queryByRole("dialog", { name: "Erasure details" })).toBeNull());
      await waitFor(() => expect(screen.getByRole("heading", { name: "Words kept out after erasures" })).toHaveFocus());
    });

    it("links no panel from a speaker erasure that did not reach the selected namespace", async () => {
      signIn(["writer"], "admin");
      const sales = JSON.stringify({ namespaces: ["sales"], identifiers: { emails: 1 } });
      const dialog = await openDetails(
        { ...SPEAKER_ROW, scope_value: sales },
        { ...userStatus(), scope_type: "speaker", scope_value: sales },
      );
      expect(within(dialog).getByText("Speaker · a person (1 email)")).toBeInTheDocument();
      expect(within(dialog).queryByRole("button", { name: "Words kept out" })).toBeNull();
    });

    it("offers an org admin the erase of the user once a speaker erasure started, its email filled in", async () => {
      signIn(["org_admin"]);
      vi.mocked(speakerPreview).mockResolvedValueOnce({
        namespaces: [],
        preview_id: "0b6f5a4e-2d1c-4f7a-9e3b-5c8d7a6f1e20",
        preview_sha256: "f".repeat(64),
        leads_with_unchecked: false,
        as_of: "2026-12-01T00:00:00",
        truncated: false,
        unchecked_namespaces: [],
      });
      vi.mocked(requestSpeakerErasure).mockResolvedValueOnce({ erasure_id: "e9", status: "in_progress" });
      render(<ErasuresPanel />);
      await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
      const choose = await screen.findByRole("dialog", { name: "Erase data" });
      await userEvent.click(within(choose).getByRole("radio", { name: "A person's words and items across sources" }));
      await userEvent.click(within(choose).getByRole("button", { name: "Continue" }));
      await userEvent.type(screen.getByLabelText("Email addresses"), "dana@acme.com");
      await userEvent.click(screen.getByRole("button", { name: "Preview" }));
      await userEvent.click(await screen.findByRole("button", { name: "Continue" }));
      await userEvent.type(screen.getByRole("textbox", { name: "Type erase to confirm." }), "erase");
      await userEvent.click(screen.getByRole("button", { name: "Erase" }));
      expect(await screen.findByRole("button", { name: "Erase data" })).toBeInTheDocument();
      const opts = vi.mocked(toast).mock.calls.at(-1)?.[2];
      expect(opts?.action?.label).toBe("Also erase what is filed under this email…");
      act(() => opts?.action?.run());
      const dialog = await screen.findByRole("dialog", { name: "Erase data" });
      expect(within(dialog).queryByRole("radio")).toBeNull();
      expect(within(dialog).getByText("One user id, across the org")).toBeInTheDocument();
      expect(within(dialog).getByLabelText("User id")).toHaveValue("dana@acme.com");
      await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
      await waitFor(() =>
        expect(api.requestErasure).toHaveBeenCalledWith(
          "dev",
          { scope_type: "user_id", scope_value: "dana@acme.com" },
          "alice",
          expect.anything(),
        ),
      );
    });

    it("previews the name-only matches again on the speaker page, with the erasure's namespaces", async () => {
      signIn(["org_admin"]);
      const wide = JSON.stringify({ namespaces: ["ns1", "ns2"], identifiers: { emails: 1 } });
      const dialog = await openDetails(
        { ...SPEAKER_ROW, scope_value: wide },
        { ...userStatus(), scope_type: "speaker", scope_value: wide, name_only_not_erased: 2 },
      );
      expect(within(dialog).queryByText(/Preview again by name/)).toBeNull();
      await userEvent.click(within(dialog).getByRole("button", { name: "Preview again" }));
      expect(screen.queryByRole("dialog", { name: "Erasure details" })).toBeNull();
      expect(screen.getByRole("heading", { name: "Erase a person's words" })).toBeInTheDocument();
      expect(screen.getByRole("radio", { name: "Chosen namespaces" })).toBeChecked();
      expect(screen.getByRole("checkbox", { name: "ns1" })).toBeChecked();
      expect(screen.getByRole("checkbox", { name: "ns2" })).toBeChecked();
      expect(screen.getByLabelText("Email addresses")).toHaveValue("");
    });

    it("tells a namespace admin on another namespace to switch to the erasure's before previewing again", async () => {
      signIn(["writer"], "admin");
      const other = JSON.stringify({ namespaces: ["ns2"], identifiers: { emails: 1 } });
      const dialog = await openDetails(
        { ...SPEAKER_ROW, scope_value: other },
        { ...userStatus(), scope_type: "speaker", scope_value: other, name_only_not_erased: 2 },
      );
      expect(within(dialog).getByText(/Switch to ns2 to preview again/)).toBeInTheDocument();
      expect(within(dialog).queryByRole("button", { name: "Preview again" })).toBeNull();
    });

    it("lets a namespace admin preview again the erasure of the namespace they are on", async () => {
      signIn(["writer"], "admin");
      const dialog = await openDetails(SPEAKER_ROW, {
        ...userStatus(),
        scope_type: "speaker",
        scope_value: scope,
        name_only_not_erased: 2,
      });
      await userEvent.click(within(dialog).getByRole("button", { name: "Preview again" }));
      expect(screen.getByRole("heading", { name: "Erase a person's words" })).toBeInTheDocument();
      expect(screen.getByText("Namespace:")).toHaveTextContent("Namespace: ns1");
    });

    it("says the name-only line in words to a caller who may not preview a person's words", async () => {
      const dialog = await openDetails(SPEAKER_ROW, {
        ...userStatus(),
        scope_type: "speaker",
        scope_value: scope,
        name_only_not_erased: 2,
      });
      expect(within(dialog).getByText(/Preview again by name to include them/)).toBeInTheDocument();
      expect(within(dialog).queryByRole("button", { name: "Preview again" })).toBeNull();
    });

    it("offers a completed user erasure's words and items across sources, its email filled in", async () => {
      signIn(["org_admin"]);
      const dialog = await openDetails(
        { ...USER_ROW, scope_value: "dana@acme.com" },
        userStatus({ scope_value: "dana@acme.com" }),
      );
      await userEvent.click(
        within(dialog).getByRole("button", { name: "Also erase their words and items across sources…" }),
      );
      expect(screen.getByRole("heading", { name: "Erase a person's words" })).toBeInTheDocument();
      expect(screen.getByLabelText("Email addresses")).toHaveValue("dana@acme.com");
    });

    it("fills no email in for a user id that is not one, and offers nothing for a running user erasure", async () => {
      signIn(["org_admin"]);
      const dialog = await openDetails(USER_ROW, userStatus());
      await userEvent.click(
        within(dialog).getByRole("button", { name: "Also erase their words and items across sources…" }),
      );
      expect(screen.getByLabelText("Email addresses")).toHaveValue("");
      cleanup();
      const running = await openDetails(USER_ROW, userStatus({ status: "in_progress", verified_at: null }));
      expect(within(running).queryByRole("button", { name: /Also erase their words/ })).toBeNull();
    });
  });
});
