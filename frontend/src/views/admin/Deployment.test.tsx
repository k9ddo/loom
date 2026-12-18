import { cleanup, render, screen, within } from "../../test/rtl";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import * as deployment from "../../api/deployment";
import type { DeploymentStatus } from "../../api/deployment";
import { useStore } from "../../lib/state";
import { Deployment } from "./Deployment";

vi.mock("../../api/deployment", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/deployment")>();
  return { ...actual, getDeploymentStatus: vi.fn() };
});

const PLATFORM = {
  authenticated: true,
  subject: "ops@example.com",
  org: "acme",
  namespaces: [],
  roles: ["PLATFORM_ADMIN"],
  wielded_roles: ["PLATFORM_ADMIN"],
};

const STATUS: DeploymentStatus = {
  shape: "clickhouse+postgres",
  deployment_id: "d-1",
  authority: "postgres",
  authority_epoch: 3,
  clickhouse: { kind: "clickhouse", address: "ch.example:8443/loom", version: "26.11.20.21", secure: true },
  postgres: { kind: "postgres", address: "pg.example:5432/loom", version: "18.1", secure: true },
  version: "1.5.0",
  build_commit: "abc1234",
  moves: [
    {
      move_id: "m-1",
      role: "target",
      source: "ClickHouse http://loom@old:8123/loom",
      target: "ClickHouse https://default@ch.example:8443/loom + Postgres postgres://loom:***@pg.example:5432/loom",
      from_shape: "clickhouse",
      to_shape: "clickhouse+postgres",
      state: "moved",
      started_at: "2026-12-01 10:00:00.000",
      updated_at: "2026-12-01 10:05:00.000",
      actor: "ops@bastion",
    },
  ],
  next_moves: [
    {
      to_shape: "clickhouse+postgres",
      what: "onto another Postgres, such as a managed one, beside this ClickHouse",
      command: "loom deployment move --to-postgres postgres://<user>@<host>:5432/<database>",
    },
  ],
  bring_in: [
    {
      what: "another installation's orgs into orgs that exist here",
      command: "loom instance merge --from https://<loom-host> --from-token-file <token> --org <org>",
    },
  ],
};

beforeEach(() => useStore.setState({ whoami: PLATFORM as never }));
afterEach(() => {
  cleanup();
  vi.clearAllMocks();
  useStore.setState({ whoami: null });
});

describe("Deployment", () => {
  it("shows the stores, the moves and the commands of the moves open to the deployment", async () => {
    vi.mocked(deployment.getDeploymentStatus).mockResolvedValue(STATUS);
    render(<Deployment />);
    const stores = await screen.findByRole("table", { name: "Stores" });
    expect(within(stores).getByText("ch.example:8443/loom")).toBeInTheDocument();
    expect(within(stores).getByText("pg.example:5432/loom")).toBeInTheDocument();
    expect(screen.getByText(/Live memory is kept in Postgres \(authority epoch 3\)/)).toBeInTheDocument();
    const moves = screen.getByRole("table", { name: "Moves" });
    expect(within(moves).getByText("Moved to")).toBeInTheDocument();
    expect(within(moves).getByText("Moved")).toBeInTheDocument();
    expect(screen.getByText(STATUS.next_moves[0].command)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: `Copy the command: ${STATUS.next_moves[0].what}` })).toBeInTheDocument();
    expect(screen.getByText(STATUS.bring_in[0].command)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: `Copy the command: ${STATUS.bring_in[0].what}` })).toBeInTheDocument();
  });

  it("names an absorb by what it did to the orgs", async () => {
    vi.mocked(deployment.getDeploymentStatus).mockResolvedValue({
      ...STATUS,
      moves: [{ ...STATUS.moves[0], move_id: "absorb:d1:globex", from_shape: "clickhouse", to_shape: "clickhouse" }],
    });
    render(<Deployment />);
    const moves = await screen.findByRole("table", { name: "Moves" });
    expect(within(moves).getByText("Orgs absorbed here")).toBeInTheDocument();
  });

  it("says an absorb's passes wait for the last run, and a source that kept orgs serves them", async () => {
    const absorb = { ...STATUS.moves[0], move_id: "absorb:d1:globex", from_shape: "clickhouse" as const };
    vi.mocked(deployment.getDeploymentStatus).mockResolvedValue({
      ...STATUS,
      moves: [
        { ...absorb, state: "copying" },
        { ...absorb, role: "source", state: "copied" },
      ],
    });
    render(<Deployment />);
    const moves = await screen.findByRole("table", { name: "Moves" });
    expect(within(moves).getByText("Copying: the last run, with the source stopped, finishes")).toBeInTheDocument();
    expect(within(moves).getByText("Its absorbed orgs are suspended here; it serves the others")).toBeInTheDocument();
  });

  it("says a run that did not complete is resumed by running it again", async () => {
    vi.mocked(deployment.getDeploymentStatus).mockResolvedValue({
      ...STATUS,
      moves: [{ ...STATUS.moves[0], state: "copying" }],
    });
    render(<Deployment />);
    expect(await screen.findByText("Not completed: run it again to resume")).toBeInTheDocument();
  });

  it("reads nothing for a token that does not wield platform_admin", async () => {
    useStore.setState({ whoami: { ...PLATFORM, wielded_roles: ["WRITER"] } as never });
    render(<Deployment />);
    expect(screen.getByText("Platform admins only")).toBeInTheDocument();
    expect(deployment.getDeploymentStatus).not.toHaveBeenCalled();
  });
});
