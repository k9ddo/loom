"""Environment-driven configuration for the Loom Control Plane.

One `Settings` object, composed from the sections of `server/settings/catalog.py`,
where every setting is declared. Every field keeps its flat name and its
`LOOM_<NAME>` env var: `settings.memory_ask_top_k` is one flat field whichever
section declares it. A value comes from, first match wins: the environment, the
dotenv file (`LOOM_ENV_FILE`), the YAML settings file (`LOOM_SETTINGS_FILE`,
`_file.py`), the default; a live override (`server.core.settings_overrides`) wins
over all of them while Loom runs.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from pydantic import PrivateAttr, model_validator
from pydantic_settings import BaseSettings, PydanticBaseSettingsSource, SettingsConfigDict
from pydantic_settings.sources import DotEnvSettingsSource

from server.core.env_file import env_file_path
from server.settings._env import DEV_JWT_SECRET, is_secret_field, unknown_env_keys
from server.settings._file import SettingsFileSource
from server.settings._loaded import LOADING, Recorded
from server.settings.catalog import (
    BUILTIN_COHERE,
    RECHECK,
    AssistantSettings,
    AuthSettings,
    ClickHouseSettings,
    CodeSettings,
    ContextSettings,
    EndUserIssuer,
    ErasureSettings,
    ExtractionSettings,
    KnowledgeSettings,
    LiveSettings,
    McpSettings,
    MemoryAskSettings,
    MemorySearchSettings,
    MemorySettings,
    MemoryWebhookSettings,
    ModelSettings,
    NamespaceSettings,
    ObservabilitySettings,
    ProviderSettings,
    RateLimitSettings,
    RuntimeSettings,
    StorageSettings,
    TaskSettings,
    TrackerSettings,
    is_builtin_cohere,
    local_rerank_alias,
    local_rerank_refusal,
    local_rerank_unserved,
)


def _named_in(dotenv_settings: PydanticBaseSettingsSource) -> str | None:
    """LOOM_SETTINGS_FILE as the dotenv file this load reads names it: pydantic's own
    merged read (keys lowercased), so `~` and several files resolve as for every value."""
    # pydantic-settings always passes its DotEnvSettingsSource here (2.5 onward).
    assert isinstance(dotenv_settings, DotEnvSettingsSource)
    return dotenv_settings.env_vars.get("loom_settings_file") or None


# Seconds a document bucket write may take to store its object before the write
# is refused: the store may date the object from the start of its upload, so the
# upload counts toward the age the originals sweep reads.
DOCUMENT_UPLOAD_BUDGET_S = 300  # not a setting: a bound the min-age floor relies on

# The names of the settings a change of which is checked against the sources' turns
# (`server.knowledge.app.copy_bounds`): the bound past which a worker's copies are
# deleted, the one past which they are withheld, and how often a source lists in full.
COPY_MAX_AGE_SETTING = "knowledge_source_worker_copy_max_age_seconds"
COPY_WITHHOLD_SETTING = "knowledge_source_worker_copy_withhold_seconds"
FULL_SYNC_INTERVAL_SETTING = "knowledge_source_sync_full_interval_seconds"
# The name of a source's document bound, whose override above what an older build reads
# waits for the fleet (`server.insights.app.setting_gates`).
MAX_DOCUMENTS_SETTING = "knowledge_source_max_documents"

# The setting whose `enforce` waits for every live process to run the outbound host check
# (`server.insights.app.setting_gates`).
OUTBOUND_HOSTS_MODE_SETTING = "outbound_hosts_mode"

# The bound on the people one namespace keeps out after person erasures, whose override
# above what an older build reads waits for the fleet (`server.insights.app.setting_gates`).
KEEP_OUT_MAX_SETTING = "erasure_keep_out_max_entries"

# The cap on a mirrored source's permission bound, which the refusal of a larger bound and
# `loom doctor`'s count of the sources read at the cap name.
PERMISSION_LAG_CAP_SETTING = "knowledge_source_permission_lag_max_seconds"

# The bound on one person's email aliases, which a refusal past it names
# (`server.auth.alias_rows.refusal`).
ALIAS_MAX_SETTING = "knowledge_identity_alias_max_per_person"

# The settings that name a destination a checked sender calls: the outbound host check
# lists the host of every URL in them (`server.core.hosts.configured_hosts`). A URL in
# any other setting (a browser origin or redirect, Loom's own address, a span filter)
# lists nothing, so it never widens the operator's list.
ENDPOINT_SETTINGS = frozenset(
    {
        # model, embedding and rerank providers, and the gateway's token endpoint
        "anthropic_base_url",
        "embedding_base_url",
        "inference_token_url",
        "local_llm_base_url",
        "openai_base_url",
        "rerank_endpoints_json",
        # the document extractors and object store
        "document_extractor_url",
        "document_extractors_json",
        "document_s3_endpoint_url",
        # identity providers
        "jwt_end_user_issuers_json",
        "oidc_backchannel_base_url",
        "oidc_issuer",
        # the cell router and the deployment behind the shared host
        "cell_router_url",
        "router_upstream_probe_url",
        "router_upstream_url",
        # repositories, the coverage source and Langfuse
        "code_coverage_source_url",
        "code_git_remote",
        "code_repos_json",
        "langfuse_url",
    }
)

# The names of the settings that hold or queue a vector index build or bound its parts,
# as `server.core.vectors.index.budget` answers with them: a `build` row's `limit`, the
# status's `budget_limit`.
VECTOR_BUDGET_SETTING = "vector_index_memory_budget_bytes"
VECTOR_ORG_SHARE_SETTING = "vector_index_memory_org_share_max"
VECTOR_BUILDS_SETTING = "vector_index_builds_in_flight"
VECTOR_ORG_BUILDS_SETTING = "vector_index_builds_in_flight_per_org"
VECTOR_PART_BUDGET_SETTING = "vector_index_part_budget"

# What `storage=chdb` (Loom Lite) changes from the server's defaults (`_lite_defaults`).
LITE_DEFAULTS: dict[str, Any] = {
    "auth_required": False,
    # With sign-in turned on, people sign up in the dashboard (trust-network), as on
    # the standalone stack: no gateway stands in front of a loopback Lite.
    "self_signup": "open",
    "embedding_model": "local",
    # One copy of each model for every data directory on the machine.
    "local_embedding_model_dir": "~/.loom/models",
    "background_workers": "on",
    "shutdown_ready_delay_s": 0,
    "assistant_enabled": True,
    # The chDB engine shares the server's memory: one full-size upload at a time.
    "max_in_flight_uploads": 1,
    # One process serves requests and workers: with sign-in on and more scheduled copy
    # rules due than one pass runs, the next pass still waits the worker's interval.
    "copy_rule_runs_behind_interval_seconds": 900,
    # No compiler tier: Lite installs no SCIP producer, and one found on a host short of
    # its memory re-runs its whole job (~15 GB for scip-python) every pass. A switch the
    # user sets turns its tier back on. COMPILER_TIER_SWITCHES (observability/problems.py)
    # lists the tiers; test_chdb.py fails when one of them is on under Lite.
    "code_scip_delta_enabled": False,
    "code_scip_full_enabled": False,
    "code_scip_ts_delta_enabled": False,
    "code_scip_py_delta_enabled": False,
    "code_scip_go_delta_enabled": False,
    "code_scip_jvm_delta_enabled": False,
}
# Ask AI's model, unless the operator names a provider of their own: a free model on the
# machine's own Ollama, the default `local_llm_base_url`.
LITE_ASSISTANT = {"assistant_provider": "local", "assistant_model": "qwen3:8b"}
# The code plane's working directories, under the data directory rather than wherever
# `loom lite` was started.
LITE_DIRECTORIES = {
    "code_repos_root": "var/code_repos/self",
    "code_scip_checkout_dir": "var/code_repos/checkout",
    "code_scip_lock_dir": "var/cron/locks",
    "code_scip_go_modcache": "var/gocache",
    "code_scip_jvm_cache": "var/jvmcache",
}


class Settings(
    AssistantSettings,
    ClickHouseSettings,
    ProviderSettings,
    ModelSettings,
    AuthSettings,
    RateLimitSettings,
    RuntimeSettings,
    ContextSettings,
    McpSettings,
    MemorySearchSettings,
    MemoryAskSettings,
    ExtractionSettings,
    CodeSettings,
    TrackerSettings,
    ObservabilitySettings,
    MemorySettings,
    KnowledgeSettings,
    LiveSettings,
    TaskSettings,
    NamespaceSettings,
    ErasureSettings,
    StorageSettings,
    MemoryWebhookSettings,
    BaseSettings,
):
    # hide_input_in_errors: a load error names the field and the rule it broke,
    # never the values passed. A model-level check's error would otherwise print
    # the whole environment it was handed, secrets included, to the boot log.
    model_config = SettingsConfigDict(
        env_prefix="LOOM_",
        extra="ignore",
        validate_by_name=True,
        validate_by_alias=True,
        hide_input_in_errors=True,
    )
    # source -> the fields it supplied at load (`loaded_from`).
    _loaded_from: dict[str, frozenset[str]] = PrivateAttr(default_factory=dict)

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        # First wins: the environment, then the dotenv file, then the settings file.
        return (
            init_settings,
            Recorded(env_settings, "env"),
            Recorded(dotenv_settings, "env_file"),
            file_secret_settings,
            Recorded(SettingsFileSource(settings_cls, _named_in(dotenv_settings)), "settings_file"),
        )

    def __init__(self, **values: Any) -> None:
        LOADING.clear()
        super().__init__(**values)
        self._loaded_from = dict(LOADING)

    @classmethod
    def validated(
        cls, values: Mapping[str, Any], *, dashboard_local_llm_root: str = ""
    ) -> Settings:
        """`values` (every field) validated as one object under the rules a load runs,
        reading no source: the environment and the files were read at load and may have
        changed or broken since. `model_validate` would run `__init__`, which reads them.
        A warning the load gave about the same values is not given again (`RECHECK`)."""
        out = cls.__new__(cls)
        # What `BaseModel.__init__` runs, with a validation context.
        cls.__pydantic_validator__.validate_python(
            dict(values),
            self_instance=out,
            context={RECHECK: True, "dashboard_local_llm_root": dashboard_local_llm_root},
        )
        return out

    def rerank_defaults(self) -> dict[str, str]:
        """The code and knowledge search default rerankers, stripped, by variable."""
        return {
            "LOOM_CODE_SEARCH_RERANK_DEFAULT": self.code_search_rerank_default.strip(),
            "LOOM_KNOWLEDGE_SEARCH_RERANK_DEFAULT": self.knowledge_search_rerank_default.strip(),
        }

    def loaded_from(self, source: str) -> frozenset[str]:
        """The fields `source` (env, env_file, env_copied_from_env_file, settings_file,
        env_copied_from_settings_file) supplied when this object loaded."""
        return self._loaded_from.get(source, frozenset())

    @model_validator(mode="after")
    def _resolve_conflict_resolver(self) -> Settings:
        """Unset, the conflict resolver is on unless the LLM provider or its model's
        provider is `fake` or `none`; over an environment that sets `none` it follows a
        Models & keys configuration (`follow_llm_configuration`). An explicit value is
        never overridden. A missing key does not turn it off: writes are still marked, and
        the worker judges them once the key is there. Under `none` an explicit true refuses
        to load: writes would be marked for a judge that never runs."""
        if "memory_conflict_resolver_enabled" not in self.model_fields_set:
            self.memory_conflict_resolver_enabled = self._conflict_resolver_default()
            self._inferred_fields |= {"memory_conflict_resolver_enabled"}
        elif self.memory_conflict_resolver_enabled and self.llm_disabled():
            raise ValueError(
                "LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED=true needs an LLM, and "
                "LOOM_LLM_PROVIDER=none runs no server-side LLM job: unset one of them"
            )
        return self

    def _conflict_resolver_default(self) -> bool:
        """The conflict resolver's switch when no source sets it."""
        return not {"fake", "none"} & {self.llm_provider, self.conflict_resolver_provider()}

    def follow_llm_configuration(self, environment_provider: str) -> None:
        """Resolve the conflict resolver's switch again, when no source set it and the
        environment's LLM provider is `none`, for the LLM a Models & keys configuration
        (or its reset) put in force at runtime, by the load's rule
        (`_conflict_resolver_default`): it reads the providers of the LLM and of
        `conflict_resolver_model`, which a configuration does not set, and no key. Resolved
        only at load, it would stay off under the dashboard's LLM, at every restart too,
        since the saved configuration is applied after the load, and no setting could turn
        it on beside `none`. Over any other environment the switch keeps its load-time
        answer, as an explicit LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED does."""
        if (
            environment_provider == "none"
            and "memory_conflict_resolver_enabled" in self._inferred_fields
        ):
            self.memory_conflict_resolver_enabled = self._conflict_resolver_default()

    def conflict_resolver_waits_for_llm(self) -> bool:
        """Whether the conflict resolver's switch is off only until an LLM is in force: no
        source set it and LOOM_LLM_PROVIDER=none is, so an LLM coming into force turns it
        on (`follow_llm_configuration`)."""
        return self.llm_disabled() and "memory_conflict_resolver_enabled" in self._inferred_fields

    def ch_users_per_statement(self) -> bool:
        """Whether a statement can run as a ClickHouse user other than Loom's own (the
        analyst user, `LOOM_CH_READER_USER`). chDB runs every statement as its one user:
        it ignores a login and refuses `EXECUTE AS`."""
        return self.storage != "chdb"

    def provider_of(self, model: str) -> str:
        """The provider a job's `model` runs on (`server.core.llm_provider.provider_of`)."""
        from server.core.llm_provider import provider_of

        return provider_of(model, self.llm_model, self.llm_provider)

    def conflict_resolver_provider(self) -> str:
        """The provider the conflict resolver's model runs on."""
        return self.provider_of(self.conflict_resolver_model)

    def inference_issuer(self) -> str:
        """The `iss` of the identity tokens Loom signs for an inference gateway
        (`inference_token_audience`): its public address under /v1, where the
        discovery document and the JWKS are served."""
        return f"{self.public_base_url.strip().rstrip('/')}/v1"

    @model_validator(mode="before")
    @classmethod
    def _lite_defaults(cls, data: Any) -> Any:
        """Loom Lite's defaults, under every source: what the environment, `.env` or the
        settings file names wins, and the dashboard's model settings win over all of
        them. One user with no sign-in (auth off is single-user), the local embedder
        (its width follows the model), the workers in the one process, no draining
        delay at shutdown, with no load balancer to drain, Ask AI on a local model, and
        the code plane's directories under the data directory."""
        if not (isinstance(data, dict) and data.get("storage") == "chdb"):
            return data
        root = Path(str(data.get("chdb_path") or cls.model_fields["chdb_path"].default))
        directories = {k: str(root.expanduser() / v) for k, v in LITE_DIRECTORIES.items()}
        assistant = {} if data.get("assistant_provider") else LITE_ASSISTANT
        return {**LITE_DEFAULTS, **assistant, **directories, **data}

    @model_validator(mode="after")
    def _check_chdb(self) -> Settings:
        """chDB lets one process on one machine open its directory: what needs a second
        process or another machine is refused, naming the full server."""
        if self.storage != "chdb":
            return self
        machines = {
            "LOOM_STORAGE_AUTHORITY=postgres": self.storage_authority == "postgres",
            "LOOM_CELL": bool(self.cell),
            "LOOM_REPLICA_COUNT above 1": self.replica_count > 1,
            "LOOM_CH_ANALYST_HOST": bool(self.ch_analyst_host),
        }
        if self.ch_reader_user:
            raise ValueError(
                "LOOM_STORAGE=chdb runs every statement as one ClickHouse user: unset "
                "LOOM_CH_READER_USER"
            )
        # Each change that keeps the server in one process.
        processes = {
            "set LOOM_WEB_WORKERS=1": self.web_workers > 1,
            "set LOOM_WORKERS_PROCESS=inline (LOOM_WORKERS_PROCESS=child is the default)": (
                self.workers_mode() == "auto" and self.workers_process == "child"
            ),
        }
        if refused := [name for name, on in machines.items() if on]:
            raise ValueError(
                f"LOOM_STORAGE=chdb (Loom Lite) runs on one machine; {', '.join(refused)} "
                "needs the full server on ClickHouse"
            )
        if refused := [name for name, on in processes.items() if on]:
            raise ValueError(
                f"LOOM_STORAGE=chdb runs in one process, which alone opens its directory: "
                f"{'; '.join(refused)}"
            )
        return self

    @model_validator(mode="after")
    def _check_blob_age_covers_a_write(self) -> Settings:
        """With a bucket, the originals sweep deletes an object no row names once
        it is `document_blob_min_age_seconds` old, and a write stores its object
        before its row insert: the age must outlast that insert, or a slow write
        loses its bytes to the sweep. This floor is a minimum, not a proof: it
        counts the insert's retry ladders, not every read and reconnect the client
        may add, so keep the age well above it (the default is about four times the
        floor). A ladder is one attempt, then up to `ch_replica_bound_retries` more;
        the insert runs a describe of the table (a read ladder) and its own write
        ladder, and both again after a stale column cache. The pool wait
        (`ch_pool_wait_ms`) is counted on every attempt, an upper bound: a ladder
        takes its connection slot once. The upload before them counts too, up to
        DOCUMENT_UPLOAD_BUDGET_S (a slower one is refused), plus a minute for
        reconnects."""
        if not self.document_s3_bucket:
            return self
        unbounded = [
            name
            for name, value in (
                ("LOOM_CH_TIMEOUT_WRITE_S", self.ch_timeout_write_s),
                ("LOOM_CH_TIMEOUT_READ_S", self.ch_timeout_read_s),
                ("LOOM_CH_POOL_WAIT_MS", self.ch_pool_wait_ms),
            )
            if value <= 0
        ]
        if unbounded:
            raise ValueError(
                f"LOOM_DOCUMENT_S3_BUCKET needs a bounded {', '.join(unbounded)}: the originals"
                " sweep must outwait a write's row insert"
            )
        pool_s = self.ch_pool_wait_ms / 1000
        ladders_s = (1 + self.ch_replica_bound_retries) * (
            self.ch_timeout_read_s + pool_s + self.ch_timeout_write_s + pool_s
        )
        floor = DOCUMENT_UPLOAD_BUDGET_S + 2 * ladders_s + 60
        if self.document_blob_min_age_seconds < floor:
            raise ValueError(
                f"LOOM_DOCUMENT_BLOB_MIN_AGE_SECONDS must be at least {floor:.0f} with"
                f" LOOM_CH_TIMEOUT_WRITE_S={self.ch_timeout_write_s:g},"
                f" LOOM_CH_TIMEOUT_READ_S={self.ch_timeout_read_s:g},"
                f" LOOM_CH_POOL_WAIT_MS={self.ch_pool_wait_ms} and"
                f" LOOM_CH_REPLICA_BOUND_RETRIES={self.ch_replica_bound_retries}: the originals"
                " sweep must outwait a write's row insert"
            )
        return self

    @model_validator(mode="after")
    def _check_rerank_defaults(self) -> Settings:
        """The code and knowledge rerankers fail open, so a default they could never run is
        refused at load: `builtin:cohere`, which calls Cohere's own API, while the gateway
        is required, and a `builtin:local` alias that is not pinned or that
        `local_rerankers` does not list. Whether fastembed is installed is the server's
        check at boot (`boot.require_local_rerank_package`), so a script that only reads
        the settings runs without the package."""
        why = self.gateway_required_by()
        served = self.local_reranker_aliases()
        for env, name in self.rerank_defaults().items():
            if why and is_builtin_cohere(name):
                raise ValueError(f"{why} refuses {env}=builtin:cohere: rerank through the gateway")
            if refusal := local_rerank_refusal(name, served, package=False):
                raise ValueError(f"{env}={name}: {refusal}")
        return self

    @model_validator(mode="after")
    def _check_unsandboxed_git(self) -> Settings:
        """`code_self_service_git_unsandboxed` lets a plain git process connect to the
        host and port a self-service entry's remote names, with no egress proxy to vet
        the address, so it loads only where platform admins alone name that remote:
        with the platform-admin rule, and with authentication on every transport.
        That rule passes a call without a principal where auth is off; an MCP
        endpoint in open mode takes such calls with auth on, which the rule refuses,
        and the setting stays off that deployment as well. Where the sandbox is
        required no job runs as a plain process: the two settings contradict each
        other."""
        if not self.code_self_service_git_unsandboxed:
            return self
        if not self.code_self_service_platform_admin_only:
            raise ValueError(
                "LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED needs "
                "LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY: without the sandbox nothing vets "
                "the host a repository's git jobs connect to, so only a platform admin may "
                "name one"
            )
        if not self.auth_actually_required() or self.mcp_auth_mode == "open":
            raise ValueError(
                "LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED needs authentication on every transport "
                "(LOOM_AUTH_REQUIRED on, LOOM_IDENTITY_PROVIDER not single-user, "
                "LOOM_MCP_AUTH_MODE not open): only an authenticated platform admin may name "
                "the host a git job connects to"
            )
        if self.code_sandbox_required:
            raise ValueError(
                "LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED contradicts LOOM_CODE_SANDBOX_REQUIRED, "
                "which refuses every repository job where the sandbox cannot run: unset one"
            )
        return self

    @model_validator(mode="after")
    def _check_inference_identity(self) -> Settings:
        """Signing its own identity tokens, Loom needs an https public address
        for their issuer (the gateway fetches the keys there, and a key swapped
        on the way would be trusted), and they must not pass for Loom's own
        tokens, which the same RS256 keys sign: the gateway would take those."""
        if not self.inference_token_audience:
            return self
        base = urlsplit(self.public_base_url.strip())
        if not base.hostname:
            raise ValueError(
                "LOOM_INFERENCE_TOKEN_AUDIENCE needs LOOM_PUBLIC_BASE_URL, the issuer of the "
                "identity tokens Loom signs (the gateway reads its keys there)"
            )
        if base.scheme != "https" and base.hostname not in ("localhost", "127.0.0.1", "::1"):
            raise ValueError("LOOM_INFERENCE_TOKEN_AUDIENCE needs an https LOOM_PUBLIC_BASE_URL")
        if self.inference_token_audience == self.jwt_audience:
            raise ValueError(
                "LOOM_INFERENCE_TOKEN_AUDIENCE is LOOM_JWT_AUDIENCE, the audience of Loom's "
                "own tokens; name the gateway's"
            )
        if self.inference_issuer() in self.trusted_issuers():
            raise ValueError(
                "the identity tokens' issuer (LOOM_PUBLIC_BASE_URL + /v1) is one Loom's own "
                "verifier trusts (LOOM_JWT_ISSUER, LOOM_JWT_TRUSTED_ISSUERS)"
            )
        return self

    def _mask(self, key: str, value: object) -> object:
        # Only the length, so an operator can confirm it is set: even a short
        # prefix leaks too much of a low-entropy secret.
        if value in ("", None) or not is_secret_field(key):
            return value
        return f"<masked, {len(str(value))} chars>"

    def __repr__(self) -> str:
        fields = ", ".join(f"{k}={self._mask(k, v)!r}" for k, v in self.model_dump().items())
        return f"Settings({fields})"

    __str__ = __repr__


settings = Settings(_env_file=env_file_path())


def log_unknown_env_keys() -> None:
    """One boot WARN naming the LOOM_* keys no setting reads."""
    unknown = unknown_env_keys(Settings.model_fields, env_file_path())
    if unknown:
        logging.getLogger(__name__).warning(
            "LOOM_* variables that match no setting are ignored: %s", ", ".join(unknown)
        )


__all__ = [
    "ALIAS_MAX_SETTING",
    "BUILTIN_COHERE",
    "COPY_MAX_AGE_SETTING",
    "COPY_WITHHOLD_SETTING",
    "DEV_JWT_SECRET",
    "DOCUMENT_UPLOAD_BUDGET_S",
    "ENDPOINT_SETTINGS",
    "EndUserIssuer",
    "FULL_SYNC_INTERVAL_SETTING",
    "KEEP_OUT_MAX_SETTING",
    "MAX_DOCUMENTS_SETTING",
    "OUTBOUND_HOSTS_MODE_SETTING",
    "PERMISSION_LAG_CAP_SETTING",
    "Settings",
    "VECTOR_BUDGET_SETTING",
    "VECTOR_BUILDS_SETTING",
    "VECTOR_ORG_BUILDS_SETTING",
    "VECTOR_ORG_SHARE_SETTING",
    "VECTOR_PART_BUDGET_SETTING",
    "is_builtin_cohere",
    "local_rerank_alias",
    "local_rerank_refusal",
    "local_rerank_unserved",
    "log_unknown_env_keys",
    "settings",
]
