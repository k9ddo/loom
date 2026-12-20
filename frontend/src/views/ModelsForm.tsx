import { useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { NumberField } from "@clickhouse/click-ui/NumberField";
import { PasswordField } from "@clickhouse/click-ui/PasswordField";
import { Select } from "@clickhouse/click-ui/Select";
import { TextField } from "@clickhouse/click-ui/TextField";
import {
  isEmbeddingProvider,
  MODEL_JOBS,
  type LlmConfiguration,
  type LlmProvider,
  type ModelConfiguration,
  type ModelKeyProvider,
  type ModelStatus,
  type ModelValidation,
} from "../api/models";
import { Loading, Summary } from "../components/ui";

const PROVIDER_LABELS = {
  openai: "OpenAI",
  anthropic: "Anthropic",
  gemini: "Google Gemini",
  compatible: "Custom embedding provider",
};
const errorMessages: Record<string, string> = {
  missing_key: "Add an API key for this provider.",
  invalid_credentials: "The provider rejected access. Check credentials and model permissions.",
  quota_or_rate_limit: "Check provider billing or quota, then try again.",
  model_unavailable: "This model is not available to your API account.",
  timeout: "The provider did not respond in time. Try again.",
  invalid_output: "The model response did not match the expected format or dimensions.",
  unsupported_dimensions: "The vector tables need a dimension count that is a multiple of 8.",
  unsupported_provider: "This provider is not supported for this job.",
  endpoint_not_allowed:
    "Use a loopback address or list the host in LOOM_MODEL_ENDPOINT_INSECURE_ALLOWED with a reason.",
  gateway_required:
    "Model calls must go through the inference gateway: use a base URL at a host in LOOM_INFERENCE_GATEWAY_HOSTS, or an OpenAI-compatible provider at the gateway.",
  provider_error: "The provider check failed. Check the model and provider availability.",
};

const defaultModels: Record<LlmProvider, string> = {
  openai: "gpt-6-luna",
  anthropic: "claude-haiku-4-5",
  bedrock: "",
  local: "",
};

function llmConfiguration(provider: LlmProvider, status: ModelStatus): LlmConfiguration {
  const current = status.llm_provider === provider;
  return {
    provider,
    model: current && status.llm_model ? status.llm_model : defaultModels[provider],
    ...(provider === "local" ? { base_url: status.llm_base_url ?? "" } : {}),
    overrides: current ? status.llm_overrides : {},
    verification_models: (current && status.verification_models) || (provider === "local" ? [] : null),
  };
}

function environmentLlm(status: ModelStatus) {
  const active = (status.llm_source ?? status.source) === "environment";
  const provider = active ? status.llm_provider : status.environment_llm_provider;
  // A saved embedding-only configuration keeps following the environment across restarts.
  if (provider === "local" || provider === "none" || (active && status.source === "dashboard")) {
    return { provider, active };
  }
}

export function initialModelConfiguration(status: ModelStatus): ModelConfiguration {
  const provider = Object.hasOwn(defaultModels, status.llm_provider) ? (status.llm_provider as LlmProvider) : "openai";
  const reported = status.embedding_provider;
  const configured = isEmbeddingProvider(reported);
  const embedding = configured ? reported : "openai";
  return {
    ...(environmentLlm(status)?.active ? {} : { llm: llmConfiguration(provider, status) }),
    embedding: {
      provider: embedding,
      model:
        configured && status.embedding_model
          ? status.embedding_model
          : embedding === "gemini"
            ? "gemini-embedding-001"
            : "text-embedding-3-large",
      dimensions: configured ? status.embedding_dimensions : 3072,
      ...(embedding === "compatible"
        ? { base_url: status.embedding_base_url ?? "", send_dimensions: status.embedding_send_dimensions ?? false }
        : {}),
    },
    keys: {},
    expected_version: status.version,
  };
}

interface Props {
  status: ModelStatus;
  onValidate: (configuration: ModelConfiguration) => Promise<ModelValidation>;
  onSave: (configuration: ModelConfiguration) => Promise<void>;
}

export function ModelsForm({ status, onValidate, onSave }: Props) {
  const [configuration, setConfiguration] = useState(() => initialModelConfiguration(status));
  const [validation, setValidation] = useState<ModelValidation | null>(null);
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState("");
  const embeddingLocked = Boolean(status.embedding_change_blocked);
  const { llm } = configuration;
  const environment = environmentLlm(status);
  const change = (next: ModelConfiguration) => {
    setConfiguration(next);
    setValidation(null);
    setMessage("");
  };
  const dimensionsField = (
    <NumberField
      label="Embedding dimensions"
      required
      min={1}
      max={
        configuration.embedding.provider === "compatible"
          ? 65535
          : configuration.embedding.provider === "bedrock"
            ? 1536
            : 3072
      }
      step={1}
      disabled={embeddingLocked}
      value={configuration.embedding.dimensions}
      onChange={(value) =>
        change({
          ...configuration,
          embedding: { ...configuration.embedding, dimensions: Number(value) },
        })
      }
    />
  );
  const save = async () => {
    if (busy) return;
    setBusy(true);
    setValidation(null);
    setMessage("");
    try {
      const checked = await onValidate(configuration);
      setValidation(checked);
      if (!checked.ready) return;
      await onSave(configuration);
      setConfiguration((previous) => ({ ...previous, keys: {} }));
      setValidation(null);
      setMessage("Configuration submitted. Check activation and rebuild progress below.");
    } catch {
      setMessage(
        "Configuration was not applied. Check your connection and administrator access, then refresh and try again.",
      );
    } finally {
      setBusy(false);
    }
  };
  return (
    <form
      className="max-w-3xl space-y-6"
      onSubmit={(event) => {
        event.preventDefault();
        void save();
      }}
    >
      <div>
        <h2>Models &amp; keys</h2>
        <p className="mt-2 text-sm text-text-muted">
          Configure the models Loom uses internally. Your Claude Code or Codex login stays separate. Keys stay on the
          server; leaving a key blank keeps its existing value.
        </p>
      </div>
      <fieldset disabled={busy} className="space-y-6">
        <div className="grid gap-4 sm:grid-cols-2">
          <Select
            label="LLM provider"
            value={llm?.provider ?? "environment"}
            onSelect={(value) => {
              if (value === "environment") {
                const { llm: _, ...rest } = configuration;
                change(rest);
              } else if (Object.hasOwn(defaultModels, value)) {
                const next = llmConfiguration(value as LlmProvider, status);
                // Keep hosted job choices between hosted providers. A local switch should
                // never silently keep sending jobs to a hosted model.
                if (llm && llm.provider !== "local" && next.provider !== "local") {
                  next.overrides = llm.overrides;
                  next.verification_models = llm.verification_models;
                }
                change({ ...configuration, llm: next });
              }
            }}
          >
            {environment && (
              <Select.Item value="environment">
                {environment.provider === "none" ? "No LLM" : environment.provider} (server environment)
              </Select.Item>
            )}
            <Select.Item value="openai">OpenAI</Select.Item>
            <Select.Item value="anthropic">Anthropic (Claude)</Select.Item>
            <Select.Item value="bedrock">Amazon Bedrock</Select.Item>
            <Select.Item value="local">Local model server (no key)</Select.Item>
          </Select>
          {llm ? (
            <TextField
              label="LLM model"
              required
              value={llm.model}
              onChange={(model) => change({ ...configuration, llm: { ...llm, model } })}
            />
          ) : (
            <p className="text-sm text-text-muted">
              Test &amp; apply checks only the embedder and uses the server's startup LLM settings.
              {environment?.provider === "none" &&
                " Server-side fact extraction, summaries and generated answers are off. Embeddings and search still work."}
              {environment?.provider === "none" &&
                !environment.active &&
                " Let the extraction queue drain before applying. Waiting captures will be stored without extracting facts."}
              {environment?.active && status.llm_model && ` The current model is ${status.llm_model}.`}
            </p>
          )}
          {llm?.provider === "local" && (
            <div className="space-y-2 sm:col-span-2">
              <TextField
                label="LLM API base URL"
                type="url"
                required
                placeholder="http://localhost:11434/v1"
                value={llm.base_url ?? ""}
                onChange={(base_url) => change({ ...configuration, llm: { ...llm, base_url } })}
              />
              <p className="text-sm text-text-muted">
                Enter the API root as seen from the Loom server. Loom appends /chat/completions. A host outside loopback
                needs a reason in LOOM_MODEL_ENDPOINT_INSECURE_ALLOWED. Ask AI keeps its own endpoint.
              </p>
            </div>
          )}
          <Select
            label="Embedding provider"
            disabled={embeddingLocked}
            value={configuration.embedding.provider}
            onSelect={(provider) => {
              if (!isEmbeddingProvider(provider)) return;
              change({
                ...configuration,
                embedding: {
                  provider,
                  model:
                    provider === "bedrock"
                      ? "cohere.embed-v4:0"
                      : provider === "compatible"
                        ? ""
                        : provider === "gemini"
                          ? "gemini-embedding-001"
                          : provider === "local"
                            ? "local"
                            : "text-embedding-3-large",
                  // The server sets a local model's own width.
                  dimensions: provider === "bedrock" ? 1536 : provider === "local" ? 384 : 3072,
                },
              });
            }}
          >
            <Select.Item value="openai">OpenAI</Select.Item>
            <Select.Item value="gemini">Google Gemini</Select.Item>
            <Select.Item value="compatible">Other (OpenAI-compatible API)</Select.Item>
            <Select.Item value="bedrock">Amazon Bedrock (Cohere Embed v4)</Select.Item>
            <Select.Item value="local">Local model on this server (no key)</Select.Item>
          </Select>
          <TextField
            label="Embedding model"
            required
            disabled={embeddingLocked}
            value={configuration.embedding.model}
            onChange={(value) => change({ ...configuration, embedding: { ...configuration.embedding, model: value } })}
          />
        </div>
        {embeddingLocked && (
          <p role="note" className="text-sm text-text-muted">
            {status.embedding_change_blocked}
          </p>
        )}
        {configuration.embedding.provider === "compatible" && (
          <div className="space-y-3">
            <TextField
              label="Embedding API base URL"
              type="url"
              required
              placeholder="https://provider.example/v1"
              disabled={embeddingLocked}
              value={configuration.embedding.base_url ?? ""}
              onChange={(value) =>
                change({ ...configuration, embedding: { ...configuration.embedding, base_url: value } })
              }
            />
            {dimensionsField}
            <Checkbox
              label="Send dimensions parameter (only if the provider supports it)"
              disabled={embeddingLocked}
              checked={configuration.embedding.send_dimensions ?? false}
              onCheckedChange={(checked) =>
                change({
                  ...configuration,
                  embedding: { ...configuration.embedding, send_dimensions: checked === true },
                })
              }
            />
            <p className="text-sm text-text-muted">
              Enter the model ID above and its output dimensions here. The endpoint must support the OpenAI embeddings
              request and response format. Use HTTPS for remote services; HTTP sends the key and content unencrypted.
            </p>
          </div>
        )}
        <p className="text-sm text-text-muted">
          LLM and embedding models are configured separately. Bedrock uses the deployment's AWS credentials and local
          models need no key; no AWS access keys are saved here. Other providers use API keys.
        </p>
        {configuration.embedding.provider === "local" && (
          <p className="text-sm text-text-muted">
            Enter local (bge-small, 384 dimensions), local:bge-base (768 dimensions, slower and larger), local:minilm
            (384 dimensions), local:arctic-m-v2 (768 dimensions, multilingual, a 1.23 GB download and about 2.2 GB of
            memory in each server process, up to 3.8 GB while it embeds long texts) or local:qwen3-0.6b (1024
            dimensions, multilingual, a 1.12 GB download and about 2 GB of memory in each server process, up to 3.2 GB
            while it embeds). The model runs on this server with no key. A check of another model loads one copy; once
            applied, every server process loads its own, so set LOOM_WEB_WORKERS to the processes the server&apos;s
            memory holds copies for. The image carries local; the first check of another model downloads it into
            LOOM_LOCAL_EMBEDDING_MODEL_DIR, which must be writable.
          </p>
        )}
        {configuration.embedding.provider === "bedrock" && (
          <p className="text-sm text-text-muted">Cohere Embed v4 supports 256, 512, 1024 or 1536 dimensions.</p>
        )}
        <div className="grid gap-4 sm:grid-cols-2">
          {(Object.keys(PROVIDER_LABELS) as ModelKeyProvider[])
            .filter((provider) => provider !== "compatible" || configuration.embedding.provider === "compatible")
            .map((provider) => (
              <PasswordField
                key={provider}
                label={`${PROVIDER_LABELS[provider]} API key`}
                // Browsers ignore "off" on password inputs and autofill a saved login here;
                // "new-password" stops that, the data attributes stop password managers.
                autoComplete="new-password"
                data-1p-ignore
                data-lpignore="true"
                spellCheck={false}
                placeholder={status.configured_keys[provider] ? "Configured — leave blank to keep" : "Not configured"}
                value={configuration.keys[provider] ?? ""}
                onChange={(value) => {
                  const keys = { ...configuration.keys };
                  if (value) keys[provider] = value;
                  else delete keys[provider];
                  change({ ...configuration, keys });
                }}
              />
            ))}
        </div>
        {llm ? (
          <details className="rounded-lg border border-border p-4">
            <Summary className="font-medium">Advanced models per job</Summary>
            <p className="my-3 text-sm text-text-muted">
              Leave overrides blank to use the main model. Optional tiers stay off unless configured. Cross-provider
              overrides need that provider's key, or the deployment's AWS credentials for Bedrock.
            </p>
            <div className="grid gap-3 sm:grid-cols-2">
              {(Object.entries(MODEL_JOBS) as [keyof typeof MODEL_JOBS, string][]).map(([job, label]) => (
                <TextField
                  key={job}
                  label={label}
                  value={llm.overrides[job] ?? ""}
                  onChange={(value) => {
                    const overrides = { ...llm.overrides };
                    if (value.trim()) overrides[job] = value;
                    else delete overrides[job];
                    change({ ...configuration, llm: { ...llm, overrides } });
                  }}
                />
              ))}
              <TextField
                label={
                  llm.provider === "local"
                    ? "Verification models (comma-separated, blank turns verification off)"
                    : "Verification models (comma-separated; blank uses main model)"
                }
                value={llm.verification_models?.join(", ") ?? ""}
                onChange={(value) =>
                  change({
                    ...configuration,
                    llm: {
                      ...llm,
                      verification_models: value.trim()
                        ? value
                            .split(",")
                            .map((model) => model.trim())
                            .filter(Boolean)
                        : llm.provider === "local"
                          ? []
                          : null,
                    },
                  })
                }
              />
              {!["compatible", "local"].includes(configuration.embedding.provider) && dimensionsField}
            </div>
          </details>
        ) : (
          !["compatible", "local"].includes(configuration.embedding.provider) && dimensionsField
        )}
        <p className="text-sm text-text-muted">
          Hosted providers may charge for connection checks. Changing the embedding model requires rebuilding existing
          indexes. Rotating a key leaves them in place.
        </p>
        <div className="flex justify-end">
          <Button type="primary" htmlType="submit" loading={busy}>
            Test &amp; apply
          </Button>
        </div>
      </fieldset>
      {busy && <Loading layout="inline" label="Checking the configuration" />}
      {message && <p role="status">{message}</p>}
      {validation && (
        <ul aria-label="Provider checks" className="space-y-2 text-sm">
          {validation.checks.map((check) => (
            <li key={`${check.role}:${check.provider}:${check.model}`}>
              {check.model}: {check.ready ? "Ready" : (errorMessages[check.code] ?? "Provider check failed.")}
              {check.detail && ` (${check.detail})`}
            </li>
          ))}
        </ul>
      )}
    </form>
  );
}
