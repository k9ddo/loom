// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor } from "../test/rtl";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  discardModelConfiguration,
  getModelStatus,
  resetModelConfiguration,
  retryModelConfiguration,
  saveModelConfiguration,
  validateModelConfiguration,
  type ModelStatus,
} from "../api/models";
import { ModelsSettings } from "./ModelsSettings";
import { ApiError } from "../lib/errors";
import { invalidateShared, sharedHealth } from "../lib/sharedReads";
import { axeViolations } from "../test/axe";

vi.mock("../api/models", async (original) => ({
  ...(await original<typeof import("../api/models")>()),
  discardModelConfiguration: vi.fn(),
  getModelStatus: vi.fn(),
  resetModelConfiguration: vi.fn(),
  retryModelConfiguration: vi.fn(),
  saveModelConfiguration: vi.fn(),
  validateModelConfiguration: vi.fn(),
}));

const status: ModelStatus = {
  version: "1791195706575122049",
  source: "dashboard",
  llm_provider: "openai",
  llm_model: "gpt-test",
  environment_llm_provider: "openai",
  embedding_provider: "openai",
  embedding_model: "text-embedding-test",
  embedding_dimensions: 3072,
  configured_keys: { openai: true },
  requires_setup: false,
  llm_overrides: {},
  verification_models: null,
};

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(getModelStatus).mockResolvedValue(status);
});
afterEach(() => {
  cleanup();
  invalidateShared();
  vi.unstubAllGlobals();
});

/** Stubs fetch and reads `/v1/health` twice through the page's shared cache, which asks the
 *  server once inside its minute; returns a count of the server's health reads. */
async function readHealthTwice(): Promise<() => number> {
  const fetchHealth = vi.fn(
    async (_input: RequestInfo | URL) => new Response(JSON.stringify({ status: "ok" }), { status: 200 }),
  );
  vi.stubGlobal("fetch", fetchHealth);
  const reads = () => fetchHealth.mock.calls.filter(([input]) => input === "/v1/health").length;
  await sharedHealth();
  await sharedHealth();
  expect(reads()).toBe(1);
  return reads;
}

it("shows the environment-managed Vertex AI model without a dashboard save form", async () => {
  vi.mocked(getModelStatus).mockResolvedValue({
    ...status,
    source: "environment",
    llm_provider: "vertex",
    llm_model: "gemini-3.5-flash-lite",
  });
  render(<ModelsSettings />);
  expect(await screen.findByText("Vertex AI · gemini-3.5-flash-lite")).toBeInTheDocument();
  expect(screen.queryByRole("button", { name: "Test & apply" })).toBeNull();
});

it("says an environment with LOOM_LLM_PROVIDER=none runs no server-side LLM job, above the form that sets one", async () => {
  vi.mocked(getModelStatus).mockResolvedValue({
    ...status,
    source: "environment",
    llm_provider: "none",
    llm_model: "",
  });
  render(<ModelsSettings />);
  const title = await screen.findByText("No server-side LLM (LOOM_LLM_PROVIDER=none)");
  expect(screen.getByRole("button", { name: "Test & apply" })).toBeInTheDocument();
  expect(
    screen.getByText(
      /a save also turns on conflict resolution, which runs on LOOM_CONFLICT_RESOLVER_MODEL \(Models & keys does not set it\) and needs that model's provider key\./,
    ),
  ).toBeInTheDocument();
  const alert = title.closest('[role="status"]');
  expect(alert).not.toBeNull();
  expect(await axeViolations(alert as Element)).toEqual([]);
  cleanup();
  vi.mocked(getModelStatus).mockResolvedValue({ ...status, source: "environment" });
  render(<ModelsSettings />);
  await screen.findByRole("button", { name: "Test & apply" });
  expect(screen.queryByText("No server-side LLM (LOOM_LLM_PROVIDER=none)")).toBeNull();
});

describe("Environment configuration reset", () => {
  it("confirms intent and sends the exact displayed revision", async () => {
    vi.mocked(resetModelConfiguration).mockImplementation(async () => {
      vi.mocked(getModelStatus).mockResolvedValue({ ...status, source: "environment", version: "1791195706575122050" });
      return { config_id: "reset-id", state: "active" };
    });
    const healthReads = await readHealthTwice();
    render(<ModelsSettings />);
    fireEvent.click(await screen.findByRole("button", { name: "Use environment configuration" }));
    expect(resetModelConfiguration).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole("button", { name: "Confirm environment configuration" }));
    await waitFor(() => expect(resetModelConfiguration).toHaveBeenCalledWith(status.version));
    await screen.findByText(/server environment/);
    // The next page reads whether the server runs LLM jobs again.
    await sharedHealth();
    expect(healthReads()).toBe(2);
    expect(screen.queryByRole("button", { name: "Use environment configuration" })).toBeNull();
  });

  it("names none and the drain step only when the environment runs no server LLM", async () => {
    const confirmation = async (environment: ModelStatus["environment_llm_provider"]) => {
      cleanup();
      vi.mocked(getModelStatus).mockResolvedValue({ ...status, environment_llm_provider: environment });
      render(<ModelsSettings />);
      fireEvent.click(await screen.findByRole("button", { name: "Use environment configuration" }));
      return screen.getByText(/Remove dashboard overrides/).parentElement as HTMLElement;
    };
    const none = await confirmation("none");
    expect(none).toHaveTextContent(
      "This server's environment sets LOOM_LLM_PROVIDER=none: once applied, extraction, entity tagging, conflict " +
        "resolution and answer synthesis turn off, and extraction windows still waiting are stored without " +
        "extraction and not extracted later. Let the extraction queue drain first (loom memory extractions " +
        "shows 0 waiting in each namespace).",
    );
    expect(await axeViolations(none)).toEqual([]);
    // Neither another provider nor a server that does not send the field asks for the drain.
    for (const environment of ["openai", undefined]) {
      expect(await confirmation(environment)).not.toHaveTextContent(/LOOM_LLM_PROVIDER|drain/);
    }
    expect(resetModelConfiguration).not.toHaveBeenCalled();
  });

  it("does not offer reset during an incomplete embedding rebuild", async () => {
    vi.mocked(getModelStatus).mockResolvedValue({
      ...status,
      pending: { config_id: "pending", state: "rebuilding", error_code: "", progress: {} },
    });
    render(<ModelsSettings />);
    await screen.findByText(/Embedding configuration: rebuilding/);
    expect(screen.queryByRole("button", { name: "Use environment configuration" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Retry rebuild" })).toBeNull();
  });

  it("describes rebuild progress in plain words and keeps raw fields under details", async () => {
    vi.mocked(getModelStatus).mockResolvedValue({
      ...status,
      pending: {
        config_id: "failed-job",
        state: "failed",
        error_code: "rebuild_cleanup_failed",
        progress: { phase: "cleanup", table_index: 16, table_count: 16, rows_done: 33, cursor: 0 },
      },
    });
    render(<ModelsSettings />);
    await screen.findByText(/Step 6 of 7: Removing temporary copies, 33 rows processed\./);
    expect(screen.getByText(/The rebuild stopped at “removing temporary copies”/)).toBeTruthy();
    expect(screen.getByText("error: rebuild_cleanup_failed")).toBeTruthy();
    // Stored vectors already use the new model: only a retry can finish.
    expect(screen.getByRole("button", { name: "Retry rebuild" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Discard change" })).toBeNull();
  });

  it("discards a failed change after confirming and shows the settings in force", async () => {
    const pending = {
      config_id: "failed-job",
      state: "failed",
      error_code: "rebuild_rebuild_failed",
      progress: { phase: "rebuild" },
    };
    vi.mocked(getModelStatus).mockResolvedValue({ ...status, pending });
    vi.mocked(discardModelConfiguration).mockImplementation(async (config_id) => {
      vi.mocked(getModelStatus).mockResolvedValue(status);
      return { config_id, state: "active" };
    });
    render(<ModelsSettings />);
    fireEvent.click(await screen.findByRole("button", { name: "Discard change" }));
    expect(discardModelConfiguration).not.toHaveBeenCalled();
    expect(screen.getByText(/Keys entered with this change are not kept/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Confirm discard" }));
    await waitFor(() => expect(discardModelConfiguration).toHaveBeenCalledWith("failed-job"));
    await waitFor(() => expect(screen.queryByText(/Embedding configuration: failed/)).toBeNull());
  });

  it("shows why the server refused a discard", async () => {
    vi.mocked(getModelStatus).mockResolvedValue({
      ...status,
      pending: { config_id: "failed-job", state: "failed", error_code: "", progress: { phase: "publish" } },
    });
    vi.mocked(discardModelConfiguration).mockRejectedValue(
      new ApiError({
        status: 409,
        message: "The rebuild already switched stored vectors to the new model (step: publish)",
      }),
    );
    render(<ModelsSettings />);
    fireEvent.click(await screen.findByRole("button", { name: "Discard change" }));
    fireEvent.click(screen.getByRole("button", { name: "Confirm discard" }));
    expect(await screen.findByText(/Couldn't discard the change: .*step: publish/)).toBeTruthy();
    // The status poll does not clear the refusal.
    await waitFor(() => expect(getModelStatus).toHaveBeenCalledTimes(2), { timeout: 4000 });
    expect(screen.getByText(/Couldn't discard the change: .*step: publish/)).toBeTruthy();
    // Nor does a failed poll hide it behind its own message.
    vi.mocked(getModelStatus).mockRejectedValue(new ApiError({ status: 503, message: "ClickHouse did not answer" }));
    expect(await screen.findByText(/Couldn't load model settings/, {}, { timeout: 4000 })).toBeTruthy();
    expect(screen.getByText(/Couldn't discard the change: .*step: publish/)).toBeTruthy();
  }, 10000);

  it("retries the displayed failed job and refreshes its checkpoint status", async () => {
    const pending = {
      config_id: "failed-job",
      state: "failed",
      error_code: "rebuild_rebuild_failed",
      progress: { cursor: 42 },
    };
    vi.mocked(getModelStatus).mockResolvedValue({ ...status, pending });
    vi.mocked(retryModelConfiguration).mockImplementation(async (config_id) => {
      vi.mocked(getModelStatus).mockResolvedValue({
        ...status,
        pending: { ...pending, state: "queued", error_code: "" },
      });
      return { config_id, state: "queued" };
    });
    render(<ModelsSettings />);
    fireEvent.click(await screen.findByRole("button", { name: "Retry rebuild" }));
    await waitFor(() => expect(retryModelConfiguration).toHaveBeenCalledWith("failed-job"));
    await screen.findByText(/Embedding configuration: queued/);
    expect(screen.getByText("cursor: 42")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Retry rebuild" })).toBeNull();
  });
});

describe("Saving", () => {
  it("keeps a saved confirmation after the form reloads on the new version", async () => {
    vi.mocked(validateModelConfiguration).mockResolvedValue({ ready: true, checks: [] });
    vi.mocked(saveModelConfiguration).mockImplementation(async () => {
      vi.mocked(getModelStatus).mockResolvedValue({ ...status, version: "1791195706575122050" });
      return { config_id: "saved-id", state: "active" };
    });
    const healthReads = await readHealthTwice();
    render(<ModelsSettings />);
    fireEvent.click(await screen.findByRole("button", { name: "Test & apply" }));
    await screen.findByText("Saved. Loom is using the new configuration.");
    // The next page reads whether the server runs LLM jobs again.
    await sharedHealth();
    expect(healthReads()).toBe(2);
  });
});

describe("Failed reads and writes", () => {
  it("says why the settings could not load instead of blaming the role", async () => {
    vi.mocked(getModelStatus).mockRejectedValue(
      new ApiError({
        status: 503,
        code: "BACKEND_UNAVAILABLE",
        message: "ClickHouse did not answer",
        detail: { category: "dependency", retryable: true },
      }),
    );
    render(<ModelsSettings />);
    expect(
      await screen.findByText("Couldn't load model settings: ClickHouse did not answer. Try again in a moment."),
    ).toBeInTheDocument();
    expect(screen.queryByText(/Platform administrator access is required/)).toBeNull();
  });

  it("says why a reset was refused", async () => {
    vi.mocked(resetModelConfiguration).mockRejectedValue(
      new ApiError({
        status: 503,
        code: "MODEL_CHANGE_IN_PROGRESS",
        message: "another model change is being applied",
        detail: { category: "capacity", retryable: true, retry_after_s: 5 },
      }),
    );
    render(<ModelsSettings />);
    fireEvent.click(await screen.findByRole("button", { name: "Use environment configuration" }));
    fireEvent.click(screen.getByRole("button", { name: "Confirm environment configuration" }));
    expect(
      await screen.findByText(
        "Couldn't reset model settings: another model change is being applied. Try again in 5 s.",
      ),
    ).toBeInTheDocument();
  });
});

describe("A reset whose connection dropped", () => {
  it("keeps the warning that the reset may have gone through", async () => {
    vi.mocked(resetModelConfiguration).mockRejectedValue(new TypeError("Failed to fetch"));
    render(<ModelsSettings />);
    fireEvent.click(await screen.findByRole("button", { name: "Use environment configuration" }));
    fireEvent.click(screen.getByRole("button", { name: "Confirm environment configuration" }));
    expect(await screen.findByText(/Couldn't reset model settings: .*may still have committed/)).toBeInTheDocument();
  });
});
