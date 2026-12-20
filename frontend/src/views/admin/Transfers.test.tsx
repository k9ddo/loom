import { act, cleanup, fireEvent, render, screen, waitFor } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Transfer } from "../../api/instance";
import { useStore } from "../../lib/state";

const api = vi.hoisted(() => ({
  listTransfers: vi.fn(),
  getTransfer: vi.fn(),
  exportOrgs: vi.fn(),
  importBundle: vi.fn(),
  deleteTransfer: vi.fn(),
  uploadBundle: vi.fn(),
  downloadBundle: vi.fn(),
  exportRemote: vi.fn(),
  getRemoteTransfer: vi.fn(),
  deleteRemoteTransfer: vi.fn(),
  relayBundle: vi.fn(),
  absorbDeployment: vi.fn(),
}));
vi.mock("../../api/instance", async (orig) => ({ ...(await orig<typeof import("../../api/instance")>()), ...api }));
// The confirm dialog renders in the app shell, not here: every confirmation says yes.
vi.mock("../../components/ConfirmDialog", () => ({ confirmAction: vi.fn().mockResolvedValue(true) }));
vi.mock("../../components/Toast", async (orig) => ({
  ...(await orig<typeof import("../../components/Toast")>()),
  toastError: vi.fn(),
}));
vi.mock("../../lib/download", () => ({ saveBlob: vi.fn() }));

import { toastError } from "../../components/Toast";
import { saveBlob } from "../../lib/download";
import { ApiError } from "../../lib/errors";
import { Transfers } from "./Transfers";

const transfer = (over: Partial<Transfer>): Transfer => ({
  id: "t1",
  kind: "export",
  status: "ready",
  requested_by: "human:root@example.com",
  orgs: ["acme"],
  namespaces: [],
  bundle_id: "",
  map_yaml: "",
  apply: false,
  expect_plan: "",
  parts: 2,
  size: 5_000_000,
  sha256: "ab",
  result: {},
  error: "",
  attempts: 1,
  created_at: "2026-01-02T03:04:05Z",
  updated_at: "2026-01-02T03:04:05Z",
  expires_at: "2026-01-05T03:04:05Z",
  ...over,
});

const PLANNED = transfer({
  id: "t2",
  kind: "import",
  status: "done",
  bundle_id: "t1",
  map_yaml: "orgs: {acme: acme-eu}",
  result: { plan: ["  namespace acme/n → create acme-eu/n", "plan d1"], digest: "d1" },
});

beforeEach(() => {
  // A list leaves out maps and results; the details read the transfer whole.
  api.listTransfers.mockResolvedValue([{ ...PLANNED, map_yaml: "", result: {} }, transfer({})]);
  api.getTransfer.mockImplementation(async (id: string) => (id === PLANNED.id ? PLANNED : transfer({})));
  api.exportOrgs.mockResolvedValue(transfer({ status: "queued" }));
  api.importBundle.mockResolvedValue(transfer({ kind: "import", status: "queued" }));
  useStore.setState({ whoami: { authenticated: true, roles: ["platform_admin"] } as never });
});
afterEach(() => {
  cleanup();
  vi.clearAllMocks();
  vi.useRealTimers();
});

describe("Transfers", () => {
  it("brings another Loom's orgs in: the export there, its parts here, and the copy there deleted", async () => {
    api.exportRemote.mockResolvedValue(transfer({ id: "e1", status: "queued" }));
    api.getRemoteTransfer.mockResolvedValue(transfer({ id: "e1", status: "ready", parts: 3 }));
    api.deleteRemoteTransfer.mockResolvedValue(transfer({ id: "e1", status: "deleted" }));
    api.relayBundle.mockResolvedValue(transfer({ id: "u1", kind: "upload", status: "queued" }));
    vi.spyOn((await import("../../api/instance")).partClock, "sleep").mockResolvedValue(undefined);
    render(<Transfers />);
    fireEvent.click(await screen.findByRole("button", { name: "Bring in from another Loom" }));
    fireEvent.change(screen.getByLabelText("The other deployment's address"), {
      target: { value: "https://team-a.example.com/" },
    });
    fireEvent.change(screen.getByLabelText(/A token of that deployment/), { target: { value: "tok-a" } });
    fireEvent.change(screen.getByLabelText("Orgs (comma separated)"), { target: { value: "acme" } });
    fireEvent.click(screen.getByRole("button", { name: "Bring in" }));
    const remote = { url: "https://team-a.example.com", token: "tok-a" };
    await waitFor(() => expect(api.deleteRemoteTransfer).toHaveBeenCalledWith(remote, "e1"));
    expect(api.exportRemote).toHaveBeenCalledWith(remote, ["acme"], []);
    expect(api.relayBundle).toHaveBeenCalledWith(
      remote,
      expect.objectContaining({ id: "e1", parts: 3 }),
      expect.any(Function),
    );
    await waitFor(() => expect(screen.queryByLabelText(/A token of that deployment/)).toBeNull());
  });

  it("names an export the source could not finish, and keeps no copy there", async () => {
    api.exportRemote.mockResolvedValue(transfer({ id: "e1", status: "failed", error: "org acme is not held" }));
    api.deleteRemoteTransfer.mockResolvedValue(transfer({ id: "e1", status: "deleted" }));
    render(<Transfers />);
    fireEvent.click(await screen.findByRole("button", { name: "Bring in from another Loom" }));
    fireEvent.change(screen.getByLabelText("The other deployment's address"), { target: { value: "https://h" } });
    fireEvent.change(screen.getByLabelText(/A token of that deployment/), { target: { value: "t" } });
    fireEvent.change(screen.getByLabelText("Orgs (comma separated)"), { target: { value: "acme" } });
    fireEvent.click(screen.getByRole("button", { name: "Bring in" }));
    expect(await screen.findByText("org acme is not held")).toBeInTheDocument();
    expect(api.relayBundle).not.toHaveBeenCalled();
    expect(api.deleteRemoteTransfer).toHaveBeenCalledWith({ url: "https://h", token: "t" }, "e1");
  });

  it("absorbs a deployment: a plan, a pass while it serves, then the last one, the passwords typed once", async () => {
    const absorb = (over: Partial<Transfer>) =>
      transfer({
        id: "a1",
        kind: "absorb",
        status: "done",
        orgs: ["globex"],
        source: { clickhouse: "https://loom@ch.team-a:8443/loom", postgres: "", live: true },
        ...over,
      });
    api.absorbDeployment
      .mockResolvedValueOnce(absorb({ result: { lines: ["absorb globex from ClickHouse", "  memory: 12 rows"] } }))
      .mockResolvedValueOnce(absorb({ apply: true, result: { lines: ["✓ copied 12 rows of globex"], rows: 12 } }))
      .mockResolvedValueOnce(
        absorb({
          apply: true,
          source: { clickhouse: "https://loom@ch.team-a:8443/loom", postgres: "", live: false },
          result: { lines: ["✓ absorbed. The source now refuses to start"], rows: 3, landed: true },
        }),
      );
    render(<Transfers />);
    fireEvent.click(await screen.findByRole("button", { name: "Absorb a deployment" }));
    fireEvent.change(screen.getByLabelText("The source's ClickHouse"), {
      target: { value: " https://loom@ch.team-a:8443/loom " },
    });
    fireEvent.change(screen.getAllByLabelText("Its password")[0], { target: { value: "ch-pw" } });
    fireEvent.change(screen.getByLabelText(/^Orgs \(optional/), { target: { value: "globex" } });
    fireEvent.change(screen.getByLabelText(/root secret/), { target: { value: "team-a-root" } });
    const sent = {
      fromClickhouse: " https://loom@ch.team-a:8443/loom ",
      clickhousePassword: "ch-pw",
      fromPostgres: "",
      postgresPassword: "",
      orgs: ["globex"],
      sourceSecret: "team-a-root",
    };
    fireEvent.click(screen.getByRole("button", { name: "Plan" }));
    expect(await screen.findByText(/memory: 12 rows/)).toBeInTheDocument();
    expect(api.absorbDeployment).toHaveBeenLastCalledWith({ ...sent, live: true, apply: false });
    fireEvent.click(screen.getByRole("button", { name: "Copy while it serves" }));
    expect(await screen.findByText(/copied 12 rows of globex/)).toBeInTheDocument();
    expect(api.absorbDeployment).toHaveBeenLastCalledWith({ ...sent, live: true, apply: true });
    fireEvent.click(screen.getByRole("button", { name: "Finish" }));
    expect(await screen.findByText(/Absorbed: the orgs are served here/)).toBeInTheDocument();
    expect(api.absorbDeployment).toHaveBeenLastCalledWith({ ...sent, live: false, apply: true });
  });

  it("follows a queued absorb to its end and names what the source still owes", async () => {
    api.absorbDeployment.mockResolvedValue(transfer({ id: "a2", kind: "absorb", status: "queued", result: {} }));
    api.getTransfer.mockResolvedValue(
      transfer({
        id: "a2",
        kind: "absorb",
        status: "done",
        result: { lines: ["  ✗ owed by the source: 4 memory deliveries"], owed: { "memory deliveries": 4 } },
      }),
    );
    render(<Transfers />);
    fireEvent.click(await screen.findByRole("button", { name: "Absorb a deployment" }));
    fireEvent.change(screen.getByLabelText("The source's ClickHouse"), { target: { value: "https://h" } });
    fireEvent.click(screen.getByRole("button", { name: "Plan" }));
    expect(await screen.findByText(/still owes 4 memory deliveries/, undefined, { timeout: 5000 })).toBeInTheDocument();
    expect(api.getTransfer).toHaveBeenCalledWith("a2", expect.anything());
  });

  it("reads a queued absorb again after a failed read and clears the error when one answers", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    api.absorbDeployment.mockResolvedValue(transfer({ id: "a3", kind: "absorb", status: "running", result: {} }));
    api.getTransfer
      .mockRejectedValueOnce(new ApiError({ status: 503, code: "unavailable", message: "the server is restarting" }))
      .mockResolvedValueOnce(transfer({ id: "a3", kind: "absorb", status: "done", result: { lines: ["✓ copied"] } }));
    render(<Transfers />);
    fireEvent.click(await screen.findByRole("button", { name: "Absorb a deployment" }));
    fireEvent.change(screen.getByLabelText("The source's ClickHouse"), { target: { value: "https://h" } });
    fireEvent.click(screen.getByRole("button", { name: "Plan" }));
    await waitFor(() => expect(api.absorbDeployment).toHaveBeenCalled());
    await act(async () => {
      await vi.advanceTimersByTimeAsync(3000);
    });
    expect(await screen.findByText(/the server is restarting/)).toBeInTheDocument();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(3000);
    });
    expect(await screen.findByText(/✓ copied/)).toBeInTheDocument();
    expect(api.getTransfer).toHaveBeenCalledTimes(2);
    expect(screen.queryByText(/the server is restarting/)).toBeNull();
  });

  it("stops reading a queued absorb once a read is refused for good, and runs a step again", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    api.absorbDeployment.mockResolvedValue(transfer({ id: "a4", kind: "absorb", status: "running", result: {} }));
    api.getTransfer.mockRejectedValue(new ApiError({ status: 404, code: "not_found", message: "no such transfer" }));
    render(<Transfers />);
    fireEvent.click(await screen.findByRole("button", { name: "Absorb a deployment" }));
    fireEvent.change(screen.getByLabelText("The source's ClickHouse"), { target: { value: "https://h" } });
    fireEvent.click(screen.getByRole("button", { name: "Plan" }));
    await waitFor(() => expect(api.absorbDeployment).toHaveBeenCalled());
    expect(screen.getByRole("button", { name: "Plan" })).toBeDisabled();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(3000);
    });
    expect(await screen.findByText(/no such transfer/)).toBeInTheDocument();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(9000);
    });
    expect(api.getTransfer).toHaveBeenCalledTimes(1);
    // The dialog no longer waits on the lost transfer: what was typed runs the next step.
    expect(screen.getByLabelText("The source's ClickHouse")).toBeEnabled();
    expect(screen.getByRole("button", { name: "Plan" })).toBeEnabled();
    api.absorbDeployment.mockResolvedValue(transfer({ id: "a5", kind: "absorb", status: "running", result: {} }));
    api.getTransfer.mockResolvedValue(
      transfer({ id: "a5", kind: "absorb", status: "done", result: { lines: ["✓ copied"] } }),
    );
    fireEvent.click(screen.getByRole("button", { name: "Copy while it serves" }));
    await waitFor(() => expect(api.absorbDeployment).toHaveBeenCalledTimes(2));
    await act(async () => {
      await vi.advanceTimersByTimeAsync(3000);
    });
    expect(await screen.findByText(/✓ copied/)).toBeInTheDocument();
    expect(api.getTransfer).toHaveBeenLastCalledWith("a5", expect.anything());
  });

  it("names a refused absorb and keeps what was typed for the next try", async () => {
    api.absorbDeployment.mockRejectedValue(
      new ApiError({
        status: 422,
        code: "validation_error",
        message: "a ClickHouse URL reads https://user@host:8443[/database]",
      }),
    );
    render(<Transfers />);
    fireEvent.click(await screen.findByRole("button", { name: "Absorb a deployment" }));
    fireEvent.change(screen.getByLabelText("The source's ClickHouse"), { target: { value: "ftp://h" } });
    fireEvent.click(screen.getByRole("button", { name: "Plan" }));
    expect(await screen.findByText(/a ClickHouse URL reads/)).toBeInTheDocument();
    expect(screen.getByLabelText("The source's ClickHouse")).toHaveValue("ftp://h");
  });

  it("is a platform admin's alone", () => {
    useStore.setState({ whoami: { authenticated: true, roles: ["org_admin"] } as never });
    render(<Transfers />);
    expect(screen.getByText("Platform admins only")).toBeInTheDocument();
    expect(api.listTransfers).not.toHaveBeenCalled();
  });

  it("exports the orgs and namespaces named, split on commas alone", async () => {
    render(<Transfers />);
    fireEvent.click(await screen.findByRole("button", { name: "Export orgs" }));
    fireEvent.change(screen.getByLabelText("Orgs (comma separated)"), { target: { value: "acme corp, beta," } });
    fireEvent.change(screen.getByLabelText(/Only these namespaces/), { target: { value: " shop floor " } });
    fireEvent.click(screen.getByRole("button", { name: "Export" }));
    await waitFor(() => expect(api.exportOrgs).toHaveBeenCalledWith(["acme corp", "beta"], ["shop floor"]));
  });

  it("plans an import of a stored bundle with its map", async () => {
    render(<Transfers />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for export t1" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Import" }));
    fireEvent.change(screen.getByLabelText(/Map file/), { target: { value: "orgs: {acme: b}" } });
    fireEvent.click(screen.getByRole("button", { name: "Plan import" }));
    await waitFor(() => expect(api.importBundle).toHaveBeenCalledWith("t1", "orgs: {acme: b}"));
  });

  it("offers a stored bundle's download and import, and neither for an import", async () => {
    const bundle = new Blob(["tar"]);
    api.downloadBundle.mockResolvedValue(bundle);
    render(<Transfers />);
    const menu = async (name: string) => {
      await userEvent.click(await screen.findByRole("button", { name }));
      return (await screen.findAllByRole("menuitem")).map((i) => i.textContent);
    };
    expect(await menu("Actions for export t1")).toEqual(["Details", "Download", "Import", "Delete"]);
    await userEvent.click(screen.getByRole("menuitem", { name: "Download" }));
    await waitFor(() => expect(saveBlob).toHaveBeenCalledWith(bundle, "loom-bundle-acme.tar"));
    expect(api.downloadBundle).toHaveBeenCalledWith(expect.objectContaining({ id: "t1" }), expect.any(Function));
    expect(await menu("Actions for import t2")).toEqual(["Details", "Delete"]);
  });

  it("offers a running transfer's delete, which a live run refuses and a run cut off ends", async () => {
    api.listTransfers.mockResolvedValue([transfer({ status: "running" })]);
    const live = new ApiError({
      status: 409,
      code: "PRECONDITION_FAILED",
      detail: { message: "transfer t1 is running: delete it once it ends" },
    });
    api.deleteTransfer.mockRejectedValueOnce(live).mockResolvedValueOnce(transfer({ status: "deleted" }));
    render(<Transfers />);
    const remove = async () => {
      await userEvent.click(await screen.findByRole("button", { name: "Actions for export t1" }));
      const items = (await screen.findAllByRole("menuitem")).map((i) => i.textContent);
      expect(items).toEqual(["Details", "Delete"]);
      await userEvent.click(screen.getByRole("menuitem", { name: "Delete" }));
    };
    await remove(); // the run is live: refused, and the toast says why
    await waitFor(() => expect(toastError).toHaveBeenCalledWith("Delete failed", live));
    await remove(); // the run was cut off: deleted
    await waitFor(() => expect(api.deleteTransfer).toHaveBeenCalledTimes(2));
    expect(api.deleteTransfer).toHaveBeenNthCalledWith(2, "t1");
    expect(toastError).toHaveBeenCalledTimes(1);
  });

  it.each([
    [{ status: "running" }, null],
    [{ status: "failed" }, null],
    [{ status: "ready" }, "the stored bundle expires"],
    [{ kind: "upload", status: "receiving" }, "the stored bundle expires"],
    [{ status: "expired" }, "the bundle expired"],
  ] as const)("names an expiry only for a bundle that is stored: %o", async (over, said) => {
    const t = transfer(over as Partial<Transfer>);
    api.listTransfers.mockResolvedValue([t]);
    api.getTransfer.mockResolvedValue(t);
    render(<Transfers />);
    await userEvent.click(await screen.findByRole("button", { name: `Actions for ${t.kind} t1` }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Details" }));
    const line = await screen.findByText(/Requested by/);
    if (said) expect(line).toHaveTextContent(said);
    else expect(line).not.toHaveTextContent("expire");
  });

  it("shows an import's plan and applies the plan reviewed", async () => {
    render(<Transfers />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for import t2" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Details" }));
    expect(await screen.findByText(/create acme-eu\/n/)).toBeInTheDocument();
    expect(api.getTransfer).toHaveBeenCalledWith("t2", expect.anything());
    fireEvent.click(screen.getByRole("button", { name: "Apply this plan" }));
    await waitFor(() => expect(api.importBundle).toHaveBeenCalledWith("t1", "orgs: {acme: acme-eu}", "d1"));
  });
});
