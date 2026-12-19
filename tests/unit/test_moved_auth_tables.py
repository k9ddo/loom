"""Every site that names a table moved to Postgres is accounted for.

Under the Postgres authority a moved table is read and written in Postgres alone once a
one-time step of the upgrade's boot has copied it (`boot.MODE_STEPS`). A ClickHouse
statement on it left on a path that mode reaches would read rows nobody writes any more, and
the per-module statement recorder tests cannot see a reader in another module. So this
census walks every module under server/ with no `pg` part in its file name (those hold the
Postgres statements) and finds each site, a top-level function, a method or a module's own
statements (`<module>`), that names a moved table: in a statement (an SQL keyword beside
`loom.<table>`), as a bare table literal (`loom.<table>`, or with ` FINAL`), or by loading a
module-level name bound to one, by name or through its module (`attempts.TABLE`). Docstrings
and logger names are not sites. Each site must be in MOVED with its kind:

- `pg:<function>`: the Postgres-mode function the site's caller reaches under
  `pg.enabled()` instead (it must exist);
- `copy`: the copy's ClickHouse read;
- `org_deletion`: org deletion's ClickHouse delete;
- `ch_only`: a path or text only ClickHouse-only reaches;
- `classification`: a table list that classifies and reads nothing.

An entry no site matches fails too, so the map stays exact.
"""

from __future__ import annotations

import ast
import functools
import importlib
from pathlib import Path

import pytest

from tests.unit._table_mentions import (
    code_strings,
    is_postgres_module,
    module_strings,
    qualified,
    text_names_table,
)

ROOT = Path(__file__).resolve().parents[2]
SERVER = ROOT / "server"
KINDS = ("copy", "org_deletion", "ch_only", "classification")

MOVED: dict[str, dict[str, str]] = {
    "auth_attempts": {
        "server/auth/attempts.py:<module>": "ch_only",
        "server/auth/attempts.py:_tallies": "pg:server.auth.pg_attempts.counts",
        "server/auth/attempts.py:_insert": "pg:server.auth.pg_attempts.insert",
        "server/auth/attempts.py:_copy_page": "copy",
        "server/cli/doctor.py:_doctor_ch_trusted_proxies_check": (
            "pg:server.cli.doctor._doctor_pg_trusted_proxies_check"
        ),
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
    },
    "oauth_signin_state": {
        "server/auth/claims.py:get": "pg:server.auth.pg_claims.get",
        "server/auth/claims.py:get_many": "pg:server.auth.pg_claims.get_many",
        "server/auth/claims.py:_swap": "pg:server.auth.claims._pg_swap",
        "server/auth/claims.py:_drop": "pg:server.auth.pg_claims.drop",
        "server/auth/claims.py:sweep_keys": "ch_only",
        "server/auth/claims.py:_delete_expired": "ch_only",
        "server/auth/claims.py:_keeper_keys": "copy",
        "server/auth/claims.py:_forget": "copy",
        "server/cli/secrets.py:in_flight": "pg:server.cli.secrets._pg_in_flight",
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
    },
    "signing_keys": {
        # READ_SQL, the refresh's read and doctor's.
        "server/auth/keyring.py:<module>": "pg:server.auth.pg_keyring.rows",
        "server/auth/keyring.py:record_root": "pg:server.auth.pg_keyring.record_root",
        "server/auth/keyring.py:rotate": "pg:server.auth.pg_keyring.insert",
        "server/auth/keyring.py:_retire": "pg:server.auth.pg_keyring.retire",
        "server/auth/keyring.py:listing": "pg:server.auth.pg_keyring.listing",
        "server/auth/keyring.py:_copy_page": "copy",
        "server/auth/keyring.py:_delete_rows": "copy",
        # SEALED's entry, which reseal_all skips under Postgres.
        "server/cli/secrets.py:<module>": "ch_only",
        "server/cli/secrets.py:_check_previous": "pg:server.auth.pg_keyring.root_record",
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
        # keyring_not_loaded's ClickHouse wording.
        "server/observability/problems.py:_keyring_read_fix": "ch_only",
    },
    "service_accounts": {
        # The name-in-use read's token leg (`_HELD_TOKENS`), and its leg of `_HEADS_HELD`,
        # which refuse_empowered sends under Postgres.
        "server/auth/self_signup.py:<module>": "pg:server.auth.self_signup.refuse_empowered",
        "server/auth/self_signup.py:_provision_agent": "pg:server.auth.pg_service_accounts.upsert",
        # The lineage hand-down's ClickHouse reads (`_BELOW`).
        "server/auth/service_accounts.py:<module>": "pg:server.auth.pg_service_accounts.made_below",
        "server/auth/service_accounts.py:agent_signup_tokens": (
            "pg:server.auth.pg_service_accounts.agent_signup_tokens"
        ),
        "server/auth/service_accounts.py:_creator_row": (
            "pg:server.auth.pg_service_accounts.creator_row"
        ),
        "server/auth/service_accounts.py:inheriting_tokens_of": (
            "pg:server.auth.pg_service_accounts.inheriting_tokens"
        ),
        "server/auth/service_accounts.py:hand_down_lineage": (
            "pg:server.auth.pg_service_accounts.made_below"
        ),
        "server/auth/service_accounts.py:_add_lineage": (
            "pg:server.auth.pg_service_accounts.set_lineage"
        ),
        "server/auth/service_accounts.py:revoke_created_by": (
            "pg:server.auth.pg_service_accounts.made_by"
        ),
        "server/auth/service_accounts.py:_revoke_all": "pg:server.auth.pg_service_accounts.revoke",
        "server/auth/service_accounts.py:_copy_page": "copy",
        "server/core/governance_fields.py:<module>": "classification",
        # `_SOURCES`'s services, read by `_pg_page` under Postgres.
        "server/cli/cell_scim.py:<module>": "pg:server.auth.pg_service_accounts.live_page",
        "server/cli/instance_export.py:_identity_sections": (
            "pg:server.auth.pg_service_accounts.export_rows"
        ),
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
        # The token leg of the count of what a user erasure leaves (`_TOKENS_MADE`).
        "server/erasure/store/writes_left.py:<module>": (
            "pg:server.erasure.store.writes_left._pg_counts"
        ),
        "server/identity/app/me_service_accounts.py:_listed_clickhouse": (
            "pg:server.identity.app.me_service_accounts._listed_postgres"
        ),
        "server/identity/app/me_service_accounts.py:_name_holder": (
            "pg:server.auth.pg_service_accounts.name_holder"
        ),
        "server/identity/app/me_service_accounts.py:me_service_accounts_revoke": (
            "pg:server.auth.pg_service_accounts.revoke"
        ),
        "server/identity/app/me_service_accounts.py:save_token": (
            "pg:server.auth.pg_service_accounts.upsert"
        ),
        "server/identity/app/token_grants.py:_unrevoked_tokens_of": (
            "pg:server.auth.pg_service_accounts.unrevoked_of"
        ),
        "server/tasks/store/repo.py:list_service_accounts": (
            "pg:server.tasks.store.pg_service_accounts.live"
        ),
        "server/tasks/store/repo.py:service_account_creator": (
            "pg:server.tasks.store.pg_service_accounts.creator"
        ),
    },
    "machine_identities": {
        # TABLE, which only the ClickHouse statements and the copy load.
        "server/auth/machines.py:<module>": "ch_only",
        "server/auth/machines.py:_stored": "pg:server.auth.pg_machines.get",
        "server/auth/machines.py:listed": "pg:server.auth.pg_machines.listed",
        "server/auth/machines.py:naming": "pg:server.auth.pg_machines.naming",
        "server/auth/machines.py:save": "pg:server.auth.pg_machines.save",
        "server/auth/machines.py:_save": "pg:server.auth.pg_machines.save",
        "server/core/governance_fields.py:<module>": "classification",
        "server/core/governance_journal.py:<module>": "classification",
        "server/auth/machines.py:verify_any_workload": "pg:server.auth.pg_machines.of_issuer",
        "server/auth/machines.py:_copy_page": "copy",
        # The admin listing's bot orgs, read from the registry under Postgres.
        "server/auth/revocation.py:_ch_active": "pg:server.auth.pg_machines.orgs_of",
        "server/auth/revocation.py:named_orgs": "pg:server.auth.pg_machines.orgs_of",
        "server/auth/scim_people.py:_Decision.ancestors": "pg:server.auth.pg_machines.active",
        "server/cli/cell_scim.py:_cutoff": "pg:server.auth.pg_machines.active",
        "server/cli/instance_export.py:_identity_sections": (
            "pg:server.auth.pg_machines.export_rows"
        ),
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
        # _AGENT_TRUSTS_SQL; under Postgres the auth retention worker reads the trusts.
        "server/observability/otel_probes.py:<module>": "pg:server.auth.pg_machines.agent_trusts",
    },
    "namespace_invites": {
        # TABLE, which only the ClickHouse statements and the copy load.
        "server/identity/store/invites.py:<module>": "ch_only",
        "server/identity/store/invites.py:put": "pg:server.identity.store.pg_invites.put",
        "server/identity/store/invites.py:_put": "pg:server.identity.store.pg_invites.put",
        "server/core/governance_fields.py:<module>": "classification",
        "server/identity/store/invites.py:get": "pg:server.identity.store.pg_invites.get",
        "server/identity/store/invites.py:open_on": "pg:server.identity.store.pg_invites.open_on",
        "server/identity/store/invites.py:made_by": "pg:server.identity.store.pg_invites.made_by",
        "server/identity/store/invites.py:_copy_page": "copy",
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
    },
    "namespace_calibration_result": {
        # NAMESPACE_TABLE, which only the ClickHouse insert loads.
        "server/memory/store/calibration.py:<module>": "ch_only",
        "server/memory/store/calibration.py:fetch_namespace_calibration": (
            "pg:server.memory.store.pg_calibration.namespace_row"
        ),
        "server/memory/store/calibration.py:fetch_namespace_model": (
            "pg:server.memory.store.pg_calibration.namespace_model"
        ),
        "server/memory/store/calibration.py:write_namespace_calibration": (
            "pg:server.memory.store.pg_calibration.upsert_namespace"
        ),
        "server/memory/app/calibration_boot.py:namespaces_step": "copy",
        "server/erasure/store/census.py:<module>": "classification",
    },
    "embedder_calibration": {
        # TABLE, which only the ClickHouse insert loads.
        "server/memory/store/calibration.py:<module>": "ch_only",
        "server/memory/store/calibration.py:fetch_global_calibration": (
            "pg:server.memory.store.pg_calibration.embedder_row"
        ),
        "server/memory/store/calibration.py:write_global_calibration": (
            "pg:server.memory.store.pg_calibration.upsert_embedder"
        ),
        "server/memory/app/calibration_boot.py:embedders_step": "copy",
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
    },
    "revoked_tokens": {
        # Under Postgres `refresh` reads by delta instead (`_refresh_postgres`).
        "server/auth/revocation.py:_read_snapshot": "ch_only",
        "server/auth/revocation.py:revoked_outright": (
            "pg:server.auth.pg_revocation.revoked_outright"
        ),
        "server/auth/revocation.py:_write": "pg:server.auth.pg_revocation.write",
        "server/auth/revocation.py:record_cutoff": "pg:server.auth.pg_revocation.write",
        "server/auth/revocation.py:_next_version": "ch_only",
        "server/auth/revocation.py:stored": "pg:server.auth.pg_revocation.stored",
        "server/auth/revocation.py:_read_revocations": "pg:server.auth.pg_revocation.rows_of",
        "server/auth/revocation.py:named_orgs": "pg:server.auth.pg_revocation.active",
        "server/auth/revocation.py:_ch_active": "pg:server.auth.pg_revocation.active",
        "server/auth/revocation.py:_copy_page": "copy",
        "server/core/governance_fields.py:<module>": "classification",
        "server/core/governance_journal.py:<module>": "classification",
        # REVOKED, which `revoked_among` reads under ClickHouse-only.
        "server/cli/instance_export.py:<module>": "pg:server.auth.pg_revocation.outright_among",
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
        # _REGISTERED_USERS_SQL; under Postgres the count is split.
        "server/insights/store/adoption_telemetry.py:<module>": (
            "pg:server.insights.store.adoption_telemetry._registered_users_pg"
        ),
    },
    "oauth_state": {
        # _T, which only the ClickHouse statements and the copy load, and the copy's
        # partition drop.
        "server/auth/oauth_store.py:<module>": "ch_only",
        "server/auth/oauth_store.py:session_families": (
            "pg:server.auth.pg_oauth_store.session_families"
        ),
        "server/auth/oauth_store.py:ClickHouseStore.save_client": (
            "pg:server.auth.pg_oauth_store.save_client"
        ),
        "server/auth/oauth_store.py:ClickHouseStore.get_client": (
            "pg:server.auth.pg_oauth_store.get_client"
        ),
        "server/auth/oauth_store.py:ClickHouseStore._save_refresh_grant": (
            "pg:server.auth.pg_oauth_store.save_refresh_grant"
        ),
        "server/auth/oauth_store.py:ClickHouseStore.refresh_grant": (
            "pg:server.auth.pg_oauth_store.refresh_grant"
        ),
        "server/auth/oauth_store.py:ClickHouseStore.owe_revocation": (
            "pg:server.auth.pg_oauth_store.owe_revocation"
        ),
        "server/auth/oauth_store.py:_copy_page": "copy",
        # Under Postgres `refresh` reads by delta instead (`_refresh_postgres`).
        "server/auth/revocation.py:_read_snapshot": "ch_only",
        "server/auth/revocation.py:revoked_outright": (
            "pg:server.auth.pg_revocation.revoked_outright"
        ),
        # `_SOURCES`'s sessions, read by `_pg_page` under Postgres.
        "server/cli/cell_scim.py:<module>": "pg:server.auth.pg_oauth_store.live_sessions",
        # SEALED's entry, skipped under Postgres, where `_lapsing_grants` reads when the
        # last of them lapses.
        "server/cli/secrets.py:<module>": "ch_only",
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
    },
    "scim_users": {
        # TABLE, which only the ClickHouse statements and the copy load.
        "server/auth/scim.py:<module>": "ch_only",
        "server/auth/scim.py:find": "pg:server.auth.pg_scim.find",
        "server/auth/scim.py:page": "pg:server.auth.pg_scim.page",
        "server/auth/scim.py:any_deactivated": "pg:server.auth.pg_scim.any_deactivated",
        "server/auth/scim.py:deleted_subjects": "pg:server.auth.pg_scim.deleted_subjects",
        "server/auth/scim.py:_row": "pg:server.auth.pg_scim.get",
        "server/auth/scim.py:_held_by_another_inactive": "pg:server.auth.pg_scim.inactive_reaching",
        "server/auth/scim.py:_write": "pg:server.auth.pg_scim.upsert",
        "server/auth/scim.py:_copy_page": "copy",
        "server/core/governance_fields.py:<module>": "classification",
        "server/core/governance_journal.py:<module>": "classification",
        "server/auth/scim_people.py:_Decision.scim_rows": "pg:server.auth.pg_scim.states",
        "server/auth/scim_people.py:_Decision.qualified": (
            "pg:server.auth.pg_scim.work_addresses_among"
        ),
        # _DEACTIVATED, which `_deactivated` reads under ClickHouse-only.
        "server/cli/instance_export.py:<module>": "pg:server.auth.pg_scim.deactivated_among",
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
    },
    "runtime_overrides": {
        # TABLE, which only the ClickHouse statements and the copy load.
        "server/core/runtime_overrides.py:<module>": "ch_only",
        "server/core/runtime_overrides.py:_write": "pg:server.core.pg_overrides.write",
        "server/core/runtime_overrides.py:_store": "pg:server.core.pg_overrides.write",
        "server/core/governance_fields.py:<module>": "classification",
        # A runtime override's rule follows its kind: the classification reads no row.
        "server/core/governance_fields.py:_field_change": "classification",
        "server/core/governance_fields.py:_rules": "classification",
        "server/core/governance_fields.py:classify": "classification",
        "server/core/governance_fields.py:record_place": "classification",
        "server/core/runtime_overrides.py:load": "pg:server.core.pg_overrides.rows",
        "server/core/runtime_overrides.py:copy_step": "copy",
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
    },
    "provider_configuration": {
        "server/insights/store/provider_configuration.py:<module>": "ch_only",
        "server/insights/store/provider_configuration.py:configurations": (
            "pg:server.insights.store.pg_provider_configuration.rows"
        ),
        "server/insights/store/provider_configuration.py:write_configuration": (
            "pg:server.insights.store.pg_provider_configuration.write"
        ),
        # The copy's source, read until the copy has passed (`boot.held_configurations`):
        # the migration fence, the early embedder check and `loom doctor` read it.
        "server/insights/store/provider_configuration.py:clickhouse_configurations": "copy",
        "server/insights/store/provider_configuration.py:copy_step": "copy",
        # SEALED's entries, which `reseal_all` skips under Postgres, where PG_SEALED's are
        # resealed by `reseal_postgres`.
        "server/cli/secrets.py:<module>": "ch_only",
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
    },
    "org_model_calls": {
        "server/identity/store/model_calls.py:insert_row": "pg:server.core.pg_model_calls.write",
        "server/identity/store/model_calls.py:get": "pg:server.core.pg_model_calls.row",
        "server/boot.py:_copy_model_calls": "copy",
        "server/llm/customer.py:_read": "pg:server.core.pg_model_calls.switched_off",
        "server/memory/app/extraction_queue.py:drop_waiting": (
            "pg:server.core.pg_model_calls.long_off"
        ),
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
    },
    "sso_links": {
        # TABLE and _UNLINKED, which only the ClickHouse statements and the copy load.
        "server/auth/sso_links.py:<module>": "ch_only",
        "server/auth/sso_links.py:reached_by_sso": "pg:server.auth.pg_sso_links.reached",
        "server/auth/sso_links.py:reaching": "pg:server.auth.pg_sso_links.reaching",
        "server/auth/sso_links.py:linked": "pg:server.auth.pg_sso_links.linked",
        "server/auth/sso_links.py:forget_account": "pg:server.auth.pg_sso_links.forget",
        "server/auth/sso_links.py:_write": "pg:server.auth.pg_sso_links.write",
        "server/auth/sso_links.py:copy_step": "copy",
        "server/core/governance_fields.py:<module>": "classification",
        "server/auth/login.py:resolve_identity_for_email": "pg:server.auth.pg_sso_links.reaching",
        "server/auth/reader_identity.py:resolve_reader": "pg:server.auth.pg_sso_links.reader_rows",
        "server/auth/scim.py:_subjects": "pg:server.auth.pg_sso_links.reaching",
        "server/auth/scim.py:_held_by_another_inactive": "pg:server.auth.pg_scim.inactive_reaching",
        "server/auth/scim_people.py:_Decision.linked_since": (
            "pg:server.auth.pg_sso_links.linked_since"
        ),
        "server/cli/instance_export.py:_identity_sections": (
            "pg:server.auth.pg_sso_links.export_rows"
        ),
        "server/cli/instance_import.py:_links": "pg:server.auth.pg_sso_links.insert_new",
        # VERIFIED_EMAIL_SQL, which only the ClickHouse statements read; the Postgres ones
        # read pg_grants.VERIFIED_EMAIL.
        "server/core/grant_sql.py:<module>": "ch_only",
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
        # STATE_TABLES' leg, left out under Postgres (`ledger_reads.pg_answered_tables`).
        "server/identity/store/namespace_census.py:<module>": (
            "pg:server.erasure.store.steps_pg.pg_holds_namespace"
        ),
    },
    "person_aliases": {
        # TABLE, which only the ClickHouse statements and the copy load.
        "server/auth/alias_rows.py:<module>": "ch_only",
        "server/auth/alias_rows.py:own": "pg:server.auth.pg_alias_rows.own",
        "server/auth/alias_rows.py:_held_in_clickhouse": "pg:server.auth.pg_alias_rows.held",
        "server/auth/alias_rows.py:write": "pg:server.auth.pg_alias_rows.upsert",
        "server/auth/alias_rows.py:copy_step": "copy",
        # The tie's statement with the alias rows, and its Postgres form beside it.
        "server/auth/aliases.py:_rows_in_clickhouse": "pg:server.auth.aliases._rows_in_postgres",
        "server/auth/aliases.py:_rows_in_postgres": "pg:server.auth.aliases._rows_in_postgres",
        "server/auth/reader_identity.py:resolve_reader": "pg:server.auth.pg_sso_links.reader_rows",
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
        # A user erasure's delete, of the copy's frozen rows too under Postgres.
        "server/erasure/store/steps_principals.py:delete_person_aliases_by_user": "copy",
    },
    "namespace_types": {
        "server/memory/app/namespace_types.py:_type_row": "pg:server.core.pg_namespace_types.row",
        "server/memory/app/namespace_types.py:_type_rows": (
            "pg:server.core.pg_namespace_types.listed"
        ),
        "server/boot.py:_copy_types": "copy",
        # The types commit in the head's transaction (`_write_registered`).
        "server/identity/app/namespace.py:_after_registered": (
            "pg:server.core.pg_namespace_types.put"
        ),
        "server/identity/app/namespace_snapshot.py:_restore_types": (
            "pg:server.core.pg_namespace_types.write"
        ),
        "server/cli/instance_export.py:_identity_sections": (
            "pg:server.core.pg_namespace_types.in_orgs"
        ),
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
    },
    "org_retention": {
        # The three cell-wide passes are not sites: `pg_org_retention.source` gives what
        # they read, the table itself under ClickHouse-only.
        "server/identity/store/retention.py:org_days": "pg:server.core.pg_org_retention.days",
        "server/identity/store/retention.py:org_row": "pg:server.core.pg_org_retention.row",
        "server/identity/store/retention.py:insert_org_row": (
            "pg:server.core.pg_org_retention.write"
        ),
        "server/boot.py:_copy_org_retention": "copy",
        "server/storage/retention_overrides.py:fetch_org_defaults": (
            "pg:server.core.pg_org_retention.defaults"
        ),
        "server/erasure/store/retention_backfill.py:_org_items": (
            "pg:server.core.pg_org_retention.page"
        ),
        # Beside the head's row, in its statement (`pg_registry.ORG_DAYS`).
        "server/identity/app/namespace.py:_registry_row": "pg:server.core.pg_registry.row",
        "server/knowledge/store/conversations.py:session_reach_rows": (
            "pg:server.core.pg_registry.select"
        ),
        # Past-time's directory leg, which the Postgres mode does not read.
        "server/memory/store/past_time.py:<module>": "ch_only",
        "server/core/governance_fields.py:<module>": "classification",
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
    },
    "sql_access": {
        "server/insights/store/sql_access.py:grants": (
            "pg:server.insights.store.pg_sql_access.grants"
        ),
        "server/insights/store/sql_access.py:covering": (
            "pg:server.insights.store.pg_sql_access.covering"
        ),
        # `rescope`'s ClickHouse-only read and write: under Postgres both are
        # `pg_sql_access.rescope`'s transaction.
        "server/insights/store/sql_access.py:held": "ch_only",
        "server/insights/store/sql_access.py:write_rows": "ch_only",
        "server/insights/store/sql_access.py:copy_step": "copy",
        # The copy's refusal while the SQL surface still reads the ClickHouse table.
        "server/insights/store/sql_access.py:_require_moved": "copy",
        # STATE_TABLES' leg, left out under Postgres (`ledger_reads.pg_answered_tables`).
        "server/identity/store/namespace_census.py:<module>": (
            "pg:server.erasure.store.steps_pg.pg_holds_namespace"
        ),
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
    },
    "instances": {
        "server/core/instances.py:<module>": "ch_only",
        "server/core/instances.py:beat": "pg:server.core.pg_instances.upsert",
        # `read_live`'s KeeperMap read: under Postgres it reads `pg_instances.live`.
        "server/core/instances.py:_read_live_keeper": "ch_only",
        "server/core/instances.py:read_below": "pg:server.core.pg_instances.below",
        "server/core/instances.py:_prune": "pg:server.core.pg_instances.prune",
        "server/core/instances.py:copy_step": "copy",
        "server/erasure/store/census.py:<module>": "classification",
        "server/erasure/store/org_scope.py:<module>": "classification",
    },
}


def _dotted(path: Path) -> str:
    return ".".join(path.relative_to(ROOT).with_suffix("").parts)


def _bound(tree: ast.Module, table: str) -> set[str]:
    """The module-level names bound to the table: a `...TABLE` name holding it, or any
    name holding its qualified name."""
    name = qualified(table)
    return {
        k
        for k, v in module_strings(tree).items()
        if v.strip() in (name, f"{name} FINAL") or (k.endswith("TABLE") and v == table)
    }


def _imports(tree: ast.Module) -> dict[str, str]:
    """Local name -> the dotted name it is bound to."""
    names = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                if a.asname:
                    names[a.asname] = a.name
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            for a in node.names:
                names[a.asname or a.name] = f"{node.module}.{a.name}"
    return names


def _site_nodes(tree: ast.Module) -> dict[str, ast.AST]:
    """Each site of a module: its top-level functions, its classes' methods, and the
    rest of its statements."""
    sites: dict[str, ast.AST] = {}
    rest: list[ast.stmt] = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            sites[node.name] = node
        elif isinstance(node, ast.ClassDef):
            for inner in node.body:
                if isinstance(inner, ast.FunctionDef | ast.AsyncFunctionDef):
                    sites[f"{node.name}.{inner.name}"] = inner
                else:
                    rest.append(inner)
        else:
            rest.append(node)
    sites["<module>"] = ast.Module(body=rest, type_ignores=[])
    return sites


def _loads(node: ast.AST, own: set[str], imported: set[str], aliases: dict[str, str]) -> bool:
    """Whether `node` loads one of the module's own bound names, or another module's
    (`imported`, dotted) by name or through its module."""
    for inner in ast.walk(node):
        if isinstance(inner, ast.Name) and isinstance(inner.ctx, ast.Load):
            if inner.id in own or aliases.get(inner.id) in imported:
                return True
        if isinstance(inner, ast.Attribute) and isinstance(inner.value, ast.Name):
            module = aliases.get(inner.value.id)
            if module and f"{module}.{inner.attr}" in imported:
                return True
    return False


def census(paths: list[Path], tables: list[str]) -> dict[str, set[str]]:
    """Each table -> the sites (`path:site`) that name it."""
    trees = {p: ast.parse(p.read_text(encoding="utf-8")) for p in paths}
    bound = {
        table: {f"{_dotted(p)}.{name}" for p, t in trees.items() for name in _bound(t, table)}
        for table in tables
    }
    found: dict[str, set[str]] = {t: set() for t in tables}
    for path, tree in trees.items():
        rel = path.relative_to(ROOT).as_posix()
        aliases = _imports(tree)
        for site, node in _site_nodes(tree).items():
            strings = code_strings(node)
            for table in tables:
                own = _bound(tree, table)
                if any(text_names_table(s, table) for s in strings) or _loads(
                    node, own, bound[table], aliases
                ):
                    found[table].add(f"{rel}:{site}")
    return found


@functools.cache
def _server_census() -> dict[str, set[str]]:
    paths = [p for p in sorted(SERVER.rglob("*.py")) if not is_postgres_module(p)]
    return census(paths, list(MOVED))


def test_every_site_naming_a_moved_table_is_listed() -> None:
    found = _server_census()
    for table, sites in MOVED.items():
        unlisted = sorted(found[table] - set(sites))
        stale = sorted(set(sites) - found[table])
        assert not unlisted, f"{table}: sites MOVED does not list: {unlisted}"
        assert not stale, f"{table}: MOVED lists sites that no longer name it: {stale}"


@pytest.mark.parametrize("table", sorted(MOVED))
def test_each_kind_is_known_and_each_postgres_function_exists(table: str) -> None:
    for site, kind in MOVED[table].items():
        if not kind.startswith("pg:"):
            assert kind in KINDS, (site, kind)
            continue
        module, _, name = kind.removeprefix("pg:").rpartition(".")
        assert callable(getattr(importlib.import_module(module), name, None)), (site, kind)


def test_the_boot_copies_the_tables_this_census_covers() -> None:
    """The ClickHouse table of each one-time step named `table_copied:<table>` is a moved
    table here, so its sites are listed and the Postgres-mode integration runs check its
    statements after the step (tests/integration/_moved_tables.py)."""
    from server import boot

    copied = [s.split(":", 1)[1] for s in boot.MODE_STEPS if s.startswith("table_copied:")]
    assert sorted(copied) == sorted(MOVED)


def _module(tmp_path: Path, name: str, text: str) -> Path:
    # Under ROOT, as the census reports paths relative to it.
    path = tmp_path / name
    path.write_text(text)
    return path


def test_a_statement_in_another_module_is_a_site(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(f"{__name__}.ROOT", tmp_path)
    path = _module(
        tmp_path,
        "reader.py",
        '"""Reads loom.auth_attempts."""\n\n\n'
        "async def recent(ch):\n"
        '    return await ch.query_all("SELECT kind FROM loom.auth_attempts LIMIT 1")\n',
    )
    assert census([path], ["auth_attempts"]) == {"auth_attempts": {"reader.py:recent"}}


def test_a_docstring_or_prose_is_not_a_site(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(f"{__name__}.ROOT", tmp_path)
    path = _module(
        tmp_path,
        "prose.py",
        '"""The attempts are rows of `loom.auth_attempts`, so every process counts them."""\n'
        "import logging\n\n"
        'log = logging.getLogger("loom.auth_attempts")\n'
        'HINT = "attempt counts live in loom.auth_attempts"\n\n\n'
        "def help():\n"
        '    """Counts rows of loom.auth_attempts."""\n'
        "    return HINT\n",
    )
    assert census([path], ["auth_attempts"]) == {"auth_attempts": set()}


def test_a_table_constant_loaded_through_its_module_is_a_site(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(f"{__name__}.ROOT", tmp_path)
    (tmp_path / "pkg").mkdir()
    owner = _module(tmp_path, "pkg/owner.py", 'TABLE = "loom.auth_attempts"\n')
    user = _module(
        tmp_path,
        "pkg/user.py",
        "from pkg import owner\n\n\n"
        "def write(ch, rows):\n"
        "    return ch.insert(owner.TABLE, rows)\n\n\n"
        "class Store:\n"
        "    def read(self, ch):\n"
        '        return ch.query_all(f"SELECT 1 FROM {owner.TABLE}")\n',
    )
    assert census([owner, user], ["auth_attempts"]) == {
        "auth_attempts": {"pkg/owner.py:<module>", "pkg/user.py:write", "pkg/user.py:Store.read"}
    }
