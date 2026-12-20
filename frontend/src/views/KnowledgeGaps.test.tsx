import { act, fireEvent, render, screen, waitFor } from "../test/rtl";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { axeViolations } from "../test/axe";
import { ApiError } from "../lib/errors";
import { KnowledgeGaps } from "./KnowledgeGaps";

// The Library's gaps tile: the grouped questions with their counts, what will appear on
// an empty list, and no tile where the op is refused or absent.

vi.mock("../api/knowledgeGaps", () => ({ listKnowledgeGaps: vi.fn(), draftKnowledgeGap: vi.fn() }));
import { draftKnowledgeGap, listKnowledgeGaps } from "../api/knowledgeGaps";

// The health answer: none, unless a case says so.
const health = vi.hoisted(() => ({
  read: vi.fn(async (): Promise<Record<string, unknown> | null> => null),
}));
vi.mock("../lib/sharedReads", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../lib/sharedReads")>()),
  sharedHealth: health.read,
}));

const NEEDS_LLM =
  "Drafting a definition needs the server's LLM, and LOOM_LLM_PROVIDER=none runs no server-side LLM job.";

const gap = {
  gap_id: "g1",
  head: "what is arr",
  samples: ["arr definition"],
  askers: 4,
  asks: 9,
  last_at: "2026-01-02T12:00:00",
};

describe("KnowledgeGaps", () => {
  beforeEach(() => {
    vi.mocked(listKnowledgeGaps).mockReset();
  });

  it("lists each gap with its askers, its asks and the questions merged into it", async () => {
    vi.mocked(listKnowledgeGaps).mockResolvedValue({
      gaps: [gap],
      built_at: "2026-01-02T13:00:00",
      enabled: true,
      capturing: true,
    });
    const { container } = render(<KnowledgeGaps org="o" namespace="ns" />);
    expect(await screen.findByText("what is arr")).toBeTruthy();
    expect(screen.getByText(/4 askers · 9 times/)).toBeTruthy();
    expect(screen.getByText("also: arr definition")).toBeTruthy();
    expect(vi.mocked(listKnowledgeGaps).mock.calls[0][0]).toEqual({ org: "o", namespace: "ns" });
    expect(await axeViolations(container)).toEqual([]);
  });

  it("says what will appear when there is no gap yet", async () => {
    vi.mocked(listKnowledgeGaps).mockResolvedValue({ gaps: [], built_at: null, enabled: true, capturing: true });
    render(<KnowledgeGaps org="o" namespace="ns" />);
    expect(await screen.findByText(/appear here, once a day/)).toBeTruthy();
  });

  it("says when recording searches is off for the namespace", async () => {
    vi.mocked(listKnowledgeGaps).mockResolvedValue({ gaps: [], built_at: null, enabled: true, capturing: false });
    render(<KnowledgeGaps org="o" namespace="ns" />);
    expect(await screen.findByText(/Recording searches is off for this namespace/)).toBeTruthy();
  });

  it("shows no tile when the deployment records no misses", async () => {
    vi.mocked(listKnowledgeGaps).mockResolvedValue({ gaps: [], built_at: null, enabled: false, capturing: null });
    const { container } = render(<KnowledgeGaps org="o" namespace="ns" />);
    await waitFor(() => expect(vi.mocked(listKnowledgeGaps).mock.settledResults[0]?.type).toBe("fulfilled"));
    await act(async () => {});
    expect(container.querySelector("section")).toBeNull();
  });

  it("says a failed read", async () => {
    vi.mocked(listKnowledgeGaps).mockRejectedValue(new ApiError({ status: 500, message: "boom" }));
    render(<KnowledgeGaps org="o" namespace="ns" />);
    expect(await screen.findByText(/Couldn't list the unanswered questions/)).toBeTruthy();
  });

  it("shows no tile when the role is refused", async () => {
    vi.mocked(listKnowledgeGaps).mockRejectedValue(new ApiError({ status: 403, code: "FORBIDDEN" }));
    const { container } = render(<KnowledgeGaps org="o" namespace="ns" />);
    await waitFor(() => expect(vi.mocked(listKnowledgeGaps).mock.settledResults[0]?.type).toBe("rejected"));
    await act(async () => {});
    expect(container.querySelector("section")).toBeNull();
  });
});

it("queues one private draft and says where to review it", async () => {
  vi.mocked(listKnowledgeGaps).mockResolvedValue({ gaps: [gap], built_at: null, enabled: true, capturing: true });
  vi.mocked(draftKnowledgeGap).mockResolvedValue({ candidate_id: "candidate" });
  render(<KnowledgeGaps org="o" namespace="ns" />);
  const action = await screen.findByRole("button", { name: "Draft definition for what is arr" });
  fireEvent.click(action);
  await screen.findByText(/Review the draft in Review queue/);
  expect(draftKnowledgeGap).toHaveBeenCalledWith({ org: "o", namespace: "ns" }, "g1");
  expect(action).toBeDisabled();
});

it("offers no draft while the server runs no LLM job, and says why", async () => {
  health.read.mockResolvedValueOnce({ llm_jobs_enabled: false });
  vi.mocked(listKnowledgeGaps).mockResolvedValue({ gaps: [gap], built_at: null, enabled: true, capturing: true });
  vi.mocked(draftKnowledgeGap).mockClear();
  const { container } = render(<KnowledgeGaps org="o" namespace="ns" />);
  // Said once on the tile; each button's description says it too.
  expect(await screen.findByText(NEEDS_LLM, { selector: "p" })).toBeTruthy();
  const action = screen.getByRole("button", { name: "Draft definition for what is arr" });
  // Focusable, so its reason is reachable, and described by it.
  expect(action).toHaveAttribute("aria-disabled", "true");
  expect(action).not.toBeDisabled();
  expect(action).toHaveAccessibleDescription(NEEDS_LLM);
  fireEvent.click(action);
  expect(draftKnowledgeGap).not.toHaveBeenCalled();
  expect(await axeViolations(container)).toEqual([]);
});

it.each([
  ["runs LLM jobs", { llm_jobs_enabled: true }],
  ["does not say", { status: "ok" }],
])("offers the draft when the health answer %s", async (_, answer) => {
  health.read.mockResolvedValueOnce(answer);
  vi.mocked(listKnowledgeGaps).mockResolvedValue({ gaps: [gap], built_at: null, enabled: true, capturing: true });
  render(<KnowledgeGaps org="o" namespace="ns" />);
  const action = await screen.findByRole("button", { name: "Draft definition for what is arr" });
  await waitFor(() => expect(health.read).toHaveBeenCalled());
  await act(async () => {});
  expect(action).not.toHaveAttribute("aria-disabled");
  expect(screen.queryByText(NEEDS_LLM)).toBeNull();
});
