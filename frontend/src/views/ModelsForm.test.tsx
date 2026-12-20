// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from "../test/rtl";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ModelStatus } from "../api/models";
import { initialModelConfiguration, ModelsForm } from "./ModelsForm";

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});
const status: ModelStatus = {
  version: "1791195706575122049",
  source: "environment",
  llm_provider: "fake",
  llm_model: "fake-echo-1",
  embedding_provider: "fake",
  embedding_model: "fake-ngram-3072",
  embedding_dimensions: 3072,
  configured_keys: {},
  requires_setup: true,
  llm_overrides: {},
  verification_models: null,
};

// Click UI's Select: the label names the trigger; the options open in a popover dialog.
function choose(label: string, option: string) {
  fireEvent.click(screen.getByLabelText(label));
  fireEvent.click(within(screen.getByRole("dialog")).getByText(option));
}

describe("Models & keys", () => {
  it.each(["local", "none"])("keeps the environment's %s LLM when changing only the embedder", async (provider) => {
    const onSave = vi.fn();
    const onValidate = vi.fn().mockResolvedValue({ ready: true, checks: [] });
    render(
      <ModelsForm
        status={{ ...status, llm_provider: provider, llm_model: provider === "local" ? "custom:3b" : "" }}
        onValidate={onValidate}
        onSave={onSave}
      />,
    );
    expect(screen.getByLabelText("LLM provider")).toHaveTextContent(provider === "local" ? "local" : "No LLM");
    expect(screen.getByText(provider === "local" ? /custom:3b/ : /fact extraction/)).toBeInTheDocument();
    expect(screen.queryByLabelText("LLM model")).toBeNull();
    choose("Embedding provider", "Local model on this server (no key)");
    fireEvent.click(screen.getByRole("button", { name: "Test & apply" }));
    await waitFor(() => expect(onSave).toHaveBeenCalledOnce());
    const expected = {
      embedding: { provider: "local", model: "local", dimensions: 384 },
      keys: {},
      expected_version: status.version,
    };
    expect(onValidate).toHaveBeenCalledWith(expected);
    expect(onSave).toHaveBeenCalledWith(expected);
  });

  it("can return to the environment's no-LLM mode without resetting the embedder", async () => {
    const onSave = vi.fn();
    const saved: ModelStatus = {
      ...status,
      source: "dashboard",
      llm_provider: "openai",
      llm_model: "gpt-test",
      environment_llm_provider: "none",
      embedding_provider: "local",
      embedding_model: "local",
      embedding_dimensions: 384,
    };
    render(
      <ModelsForm status={saved} onValidate={vi.fn().mockResolvedValue({ ready: true, checks: [] })} onSave={onSave} />,
    );
    choose("LLM provider", "No LLM (server environment)");
    expect(screen.getByText(/Let the extraction queue drain/)).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Test & apply" }));
    await waitFor(() => expect(onSave).toHaveBeenCalledOnce());
    expect(onSave.mock.calls[0][0]).not.toHaveProperty("llm");
    expect(onSave.mock.calls[0][0].embedding.provider).toBe("local");
  });

  it("says a saved LLM over the environment's no-LLM mode turns on conflict resolution", () => {
    const resolver = /saving an LLM over the server's LOOM_LLM_PROVIDER=none also turns on conflict resolution/;
    render(
      <ModelsForm status={{ ...status, llm_provider: "none", llm_model: "" }} onValidate={vi.fn()} onSave={vi.fn()} />,
    );
    // Keeping the environment's no-LLM mode changes only the embedder.
    expect(screen.queryByText(resolver)).toBeNull();
    choose("LLM provider", "OpenAI");
    expect(screen.getByText(resolver)).toHaveTextContent(
      "It runs on LOOM_CONFLICT_RESOLVER_MODEL, which this form does not set, and needs that model's provider key.",
    );
    cleanup();
    // A page that holds a saved LLM over the environment's no-LLM mode says it at load.
    render(
      <ModelsForm
        status={{
          ...status,
          source: "dashboard",
          llm_provider: "openai",
          llm_model: "gpt-test",
          environment_llm_provider: "none",
        }}
        onValidate={vi.fn()}
        onSave={vi.fn()}
      />,
    );
    expect(screen.getByText(resolver)).toBeInTheDocument();
    choose("LLM provider", "No LLM (server environment)");
    expect(screen.queryByText(resolver)).toBeNull();
    cleanup();
    // Over any other environment the switch keeps its startup answer.
    render(
      <ModelsForm
        status={{ ...status, llm_provider: "local", llm_model: "custom:3b" }}
        onValidate={vi.fn()}
        onSave={vi.fn()}
      />,
    );
    choose("LLM provider", "OpenAI");
    expect(screen.queryByText(resolver)).toBeNull();
  });

  it("saves a local server without sending the endpoint to a hosted provider", async () => {
    const onSave = vi.fn();
    render(
      <ModelsForm
        status={status}
        onValidate={vi.fn().mockResolvedValue({ ready: true, checks: [] })}
        onSave={onSave}
      />,
    );
    choose("LLM provider", "Local model server (no key)");
    fireEvent.change(screen.getByLabelText("LLM model"), { target: { value: "custom:3b" } });
    fireEvent.change(screen.getByLabelText("LLM API base URL"), { target: { value: "http://localhost:8080/v1" } });
    fireEvent.click(screen.getByRole("button", { name: "Test & apply" }));
    await waitFor(() => expect(onSave).toHaveBeenCalledOnce());
    expect(onSave.mock.calls[0][0].llm).toMatchObject({
      provider: "local",
      model: "custom:3b",
      base_url: "http://localhost:8080/v1",
      verification_models: [],
    });
    choose("LLM provider", "OpenAI");
    expect(screen.queryByLabelText("LLM API base URL")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Test & apply" }));
    await waitFor(() => expect(onSave).toHaveBeenCalledTimes(2));
    expect(onSave.mock.calls[1][0].llm).not.toHaveProperty("base_url");
  });

  it("preserves advanced choices between hosted providers and clears them for a local server", () => {
    render(<ModelsForm status={status} onValidate={vi.fn()} onSave={vi.fn()} />);
    const override = screen.getByLabelText("Memory answers");
    fireEvent.change(override, { target: { value: "claude-custom" } });
    choose("LLM provider", "Anthropic (Claude)");
    expect(override).toHaveValue("claude-custom");
    choose("LLM provider", "Local model server (no key)");
    expect(override).toHaveValue("");
  });

  it("reopens a saved local model and endpoint", () => {
    const saved: ModelStatus = {
      ...status,
      source: "dashboard",
      llm_provider: "local",
      llm_model: "custom:3b",
      llm_base_url: "http://localhost:8080/v1",
    };
    render(<ModelsForm status={saved} onValidate={vi.fn()} onSave={vi.fn()} />);
    expect(screen.getByLabelText("LLM model")).toHaveValue(saved.llm_model);
    expect(screen.getByLabelText("LLM API base URL")).toHaveValue(saved.llm_base_url);
  });

  it("submits a compatible endpoint with its own embedding key", async () => {
    const onSave = vi.fn().mockResolvedValue(undefined);
    render(
      <ModelsForm
        status={status}
        onValidate={vi.fn().mockResolvedValue({ ready: true, checks: [] })}
        onSave={onSave}
      />,
    );
    choose("Embedding provider", "Other (OpenAI-compatible API)");
    fireEvent.change(screen.getByLabelText("Embedding model"), { target: { value: "vendor/custom-embedding" } });
    fireEvent.change(screen.getByLabelText("Embedding API base URL"), {
      target: { value: "https://embedding.example/v1" },
    });
    fireEvent.change(screen.getByLabelText("Custom embedding provider API key"), {
      target: { value: "custom-test-key" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Test & apply" }));
    await waitFor(() => expect(onSave).toHaveBeenCalledOnce());
    expect(onSave.mock.calls[0][0].embedding).toMatchObject({
      provider: "compatible",
      base_url: "https://embedding.example/v1",
      model: "vendor/custom-embedding",
    });
    expect(onSave.mock.calls[0][0].keys).toEqual({ compatible: "custom-test-key" });
  });

  it("keeps browsers and password managers from filling the key fields", () => {
    render(<ModelsForm status={status} onValidate={vi.fn()} onSave={vi.fn()} />);
    choose("Embedding provider", "Other (OpenAI-compatible API)");
    for (const label of [
      "OpenAI API key",
      "Anthropic API key",
      "Google Gemini API key",
      "Custom embedding provider API key",
    ]) {
      const input = screen.getByLabelText(label);
      expect(input.getAttribute("autocomplete")).toBe("new-password");
      expect(input.hasAttribute("data-1p-ignore")).toBe(true);
      expect(input.getAttribute("data-lpignore")).toBe("true");
    }
  });

  it("locks the embedding fields with the server's reason when storage cannot rebuild", async () => {
    const onSave = vi.fn().mockResolvedValue(undefined);
    const blocked: ModelStatus = {
      ...status,
      embedding_provider: "openai",
      embedding_model: "text-embedding-3-large",
      configured_keys: { openai: true },
      requires_setup: false,
      embedding_change_blocked: "loom.memory_embeddings uses SharedReplacingMergeTree.",
    };
    render(
      <ModelsForm
        status={blocked}
        onValidate={vi.fn().mockResolvedValue({ ready: true, checks: [] })}
        onSave={onSave}
      />,
    );
    expect(screen.getByText("loom.memory_embeddings uses SharedReplacingMergeTree.")).toBeTruthy();
    expect((screen.getByLabelText("Embedding provider") as HTMLButtonElement).disabled).toBe(true);
    expect((screen.getByLabelText("Embedding model") as HTMLInputElement).disabled).toBe(true);
    expect((screen.getByLabelText("Embedding dimensions") as HTMLInputElement).disabled).toBe(true);
    fireEvent.change(screen.getByLabelText("LLM model"), { target: { value: "gpt-6-luna-mini" } });
    fireEvent.click(screen.getByRole("button", { name: "Test & apply" }));
    await waitFor(() => expect(onSave).toHaveBeenCalledOnce());
    expect(onSave.mock.calls[0][0].embedding).toMatchObject({ provider: "openai", model: "text-embedding-3-large" });
  });

  it("offers the hosted embedding providers and a local model, never the fake one", () => {
    render(<ModelsForm status={status} onValidate={vi.fn()} onSave={vi.fn()} />);
    fireEvent.click(screen.getByLabelText("Embedding provider"));
    const options = screen.getByRole("dialog").querySelectorAll("[data-value]");
    expect(Array.from(options, (option) => option.getAttribute("data-value"))).toEqual([
      "openai",
      "gemini",
      "compatible",
      "bedrock",
      "local",
    ]);
  });

  it("keeps a local embedder when only the LLM changes", async () => {
    const onSave = vi.fn().mockResolvedValue(undefined);
    const local: ModelStatus = {
      ...status,
      embedding_provider: "local",
      embedding_model: "local",
      embedding_dimensions: 384,
    };
    render(
      <ModelsForm status={local} onValidate={vi.fn().mockResolvedValue({ ready: true, checks: [] })} onSave={onSave} />,
    );
    expect(screen.queryByLabelText("Embedding dimensions")).toBeNull();
    choose("LLM provider", "Anthropic (Claude)");
    fireEvent.change(screen.getByLabelText("Anthropic API key"), { target: { value: "llm-test-key" } });
    fireEvent.click(screen.getByRole("button", { name: "Test & apply" }));
    await waitFor(() => expect(onSave).toHaveBeenCalledOnce());
    expect(onSave.mock.calls[0][0].embedding).toEqual({ provider: "local", model: "local", dimensions: 384 });
    expect(onSave.mock.calls[0][0].keys).toEqual({ anthropic: "llm-test-key" });
  });

  it("keeps configured models even when a key needs attention", () => {
    const config = initialModelConfiguration({
      ...status,
      llm_provider: "anthropic",
      llm_model: "claude-custom",
      embedding_provider: "gemini",
      embedding_model: "gemini-custom",
      embedding_dimensions: 768,
    });
    expect(config.llm?.model).toBe("claude-custom");
    expect(config.embedding).toEqual({ provider: "gemini", model: "gemini-custom", dimensions: 768 });
    expect(config.expected_version).toBe(status.version);
  });

  it("preserves native Bedrock models without asking for AWS access keys", async () => {
    const native: ModelStatus = {
      ...status,
      llm_provider: "bedrock",
      llm_model: "bedrock:profile",
      embedding_provider: "bedrock",
      embedding_model: "cohere.embed-v4:0",
      embedding_dimensions: 1536,
      requires_setup: false,
    };
    const onSave = vi.fn().mockResolvedValue(undefined);
    render(
      <ModelsForm
        status={native}
        onValidate={vi.fn().mockResolvedValue({ ready: true, checks: [] })}
        onSave={onSave}
      />,
    );
    expect((screen.getByLabelText("LLM model") as HTMLInputElement).value).toBe("bedrock:profile");
    expect((screen.getByLabelText("Embedding model") as HTMLInputElement).value).toBe("cohere.embed-v4:0");
    expect(screen.queryByLabelText(/Bedrock API key/)).toBeNull();
    expect(screen.getByText(/no AWS access keys are saved here/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Test & apply" }));
    await waitFor(() => expect(onSave).toHaveBeenCalledOnce());
    expect(onSave.mock.calls[0][0]).toMatchObject({
      llm: { provider: "bedrock", model: "bedrock:profile" },
      embedding: { provider: "bedrock", model: "cohere.embed-v4:0", dimensions: 1536 },
      keys: {},
    });
  });

  it("does not save failed validation and rechecks changed inputs", async () => {
    const onSave = vi.fn();
    const onValidate = vi.fn().mockResolvedValue({ ready: false, checks: [] });
    render(<ModelsForm status={status} onValidate={onValidate} onSave={onSave} />);
    const save = screen.getByRole("button", { name: "Test & apply" }) as HTMLButtonElement;
    fireEvent.click(save);
    await waitFor(() => expect(save.disabled).toBe(false));
    expect(onSave).not.toHaveBeenCalled();
    fireEvent.change(screen.getByLabelText("LLM model"), { target: { value: "gpt-other" } });
    onValidate.mockResolvedValue({ ready: true, checks: [] });
    fireEvent.click(save);
    await waitFor(() => expect(onSave).toHaveBeenCalledOnce());
    expect(onValidate).toHaveBeenCalledTimes(2);
    expect(onSave.mock.calls[0][0].llm.model).toBe("gpt-other");
  });

  it("sends keys only in the submission and clears them after save", async () => {
    const storageWrite = vi.fn();
    vi.stubGlobal("localStorage", { setItem: storageWrite });
    const onSave = vi.fn().mockResolvedValue(undefined);
    render(
      <ModelsForm
        status={status}
        onValidate={vi.fn().mockResolvedValue({ ready: true, checks: [] })}
        onSave={onSave}
      />,
    );
    const key = screen.getByLabelText("OpenAI API key") as HTMLInputElement;
    expect(key.type).toBe("password");
    fireEvent.change(key, { target: { value: "test-secret-value" } });
    fireEvent.click(screen.getByRole("button", { name: "Test & apply" }));
    await waitFor(() => expect(onSave).toHaveBeenCalledOnce());
    expect(onSave.mock.calls[0][0].keys).toEqual({ openai: "test-secret-value" });
    await waitFor(() => expect(key.value).toBe(""));
    expect(storageWrite).not.toHaveBeenCalled();
    vi.unstubAllGlobals();
  });

  it("does not show raw exceptions that could include credentials", async () => {
    render(
      <ModelsForm
        status={status}
        onValidate={vi.fn().mockRejectedValue(new Error("test-secret-value"))}
        onSave={vi.fn()}
      />,
    );
    fireEvent.click(screen.getByRole("button", { name: "Test & apply" }));
    await screen.findByText(/Configuration was not applied/);
    expect(screen.queryByText(/test-secret-value/)).toBeNull();
  });

  it("shows a compatible endpoint's dimensions beside its URL, not under Advanced", () => {
    render(<ModelsForm status={status} onValidate={vi.fn()} onSave={vi.fn()} />);
    choose("Embedding provider", "Other (OpenAI-compatible API)");
    const field = screen.getByLabelText("Embedding dimensions");
    expect(field.closest("details")).toBeNull();
    expect(screen.getAllByLabelText("Embedding dimensions")).toHaveLength(1);
  });

  it("shows the check's detail next to its message", async () => {
    const onValidate = vi.fn().mockResolvedValue({
      ready: false,
      checks: [
        {
          role: "llm",
          provider: "openai",
          model: "gpt-test",
          ready: false,
          code: "quota_or_rate_limit",
          detail: "HTTP 402 (insufficient_quota)",
        },
      ],
    });
    render(<ModelsForm status={status} onValidate={onValidate} onSave={vi.fn()} />);
    fireEvent.click(screen.getByRole("button", { name: "Test & apply" }));
    await screen.findByText(/Check provider billing or quota, then try again\. \(HTTP 402 \(insufficient_quota\)\)/);
  });
});
