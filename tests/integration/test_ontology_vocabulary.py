"""An ontology entry's vocabulary fields on a repository indexed in this process: a
register resolves its code refs against the index and stores the whole row, a reader who
cannot read the repository is served the refs as a count, and a write by that reader
keeps them; a ref the index does not hold, and one in a repository the writer cannot
read, are refused with the server's words; and each reader is told of a term only the
refs it may read, in the pack, the try and the startup manifest."""

from __future__ import annotations

import contextlib
import dataclasses
import shutil
import sys
import uuid
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
sys.path.insert(0, str(ROOT))

from tests.integration._indexed_repo import Repo, index_commit  # noqa: E402
from tests.integration._resources import unique_org  # noqa: E402

ORG = unique_org("vocab")
CUSTOMER_PY = """class Customer:
    def save(self, force: bool = False):
        return force


class Account:
    def save(self):
        return None
"""


@dataclasses.dataclass
class _Indexed:
    trunk: str  # the repository's trunk code namespace
    name: str  # owner/name
    rid: str  # its id


@pytest.fixture
async def indexed(
    ch_client: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[_Indexed]:
    """acme/billing-<tag> registered at its trunk with `models/customer.py` indexed."""
    from server.auth import machines
    from server.code.app.index import repo_registry
    from server.code.domain.index.remote import repo_tag
    from server.code.domain.index.repos import RepoConfig, set_registry_repos
    from server.core.ch import get_client
    from server.settings import settings

    if shutil.which("git") is None:
        pytest.skip("git is not installed")
    await get_client().connect()
    tag = uuid.uuid4().hex[:6]
    name, remote = f"acme/billing-{tag}", f"https://github.com/acme/billing-{tag}.git"
    repo = Repo(tmp_path / "billing")
    cfg = RepoConfig(
        org=ORG,
        namespace=f"code-billing-{tag}",
        repo=name,
        git_dir=str(repo.root / ".git"),
        git_remote=remote,
        git_branch="main",
        path_prefixes=("",),
        github_token="",
        source="registry",
    )
    set_registry_repos([cfg], frozenset())
    monkeypatch.setattr(settings, "code_self_service_enabled", True)

    async def no_refresh(**kw: Any) -> list[Any]:
        return []

    async def fleet_at(_ch: Any, _migration: int) -> bool:
        return True

    async def fleet_at_cached(_migration: int) -> bool:
        return True

    # The snapshot set above is the registry the handlers read.
    monkeypatch.setattr(repo_registry, "refresh_db_repos", no_refresh)
    monkeypatch.setattr(repo_registry, "registry_read", lambda: True)
    # The fleet gates, cached or not, are the unit tests'; this process is no replica of
    # a fleet.
    monkeypatch.setattr(machines, "fleet_at", fleet_at)
    monkeypatch.setattr(machines, "fleet_at_cached", fleet_at_cached)
    head = repo.commit({"models/customer.py": CUSTOMER_PY})
    await index_commit(ORG, cfg.namespace, repo, head, ["models/customer.py"])
    yield _Indexed(cfg.namespace, name, repo_tag(remote).removeprefix("repo:"))
    set_registry_repos([], frozenset())


@contextlib.contextmanager
def _admin(*namespaces: str) -> Iterator[None]:
    """In-process calls in this block act as a person's admin token on `namespaces`."""
    from server.auth.context import current_auth, set_current_auth
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role

    before = current_auth()
    set_current_auth(
        AuthInfo(
            subject="it@example.com",
            org=ORG,
            namespaces=namespaces,
            roles=(Role.ADMIN,),
            is_service_account=False,
        )
    )
    try:
        yield
    finally:
        set_current_auth(before)


async def _register(ns: str, **fields: Any) -> Any:
    from server.identity.api.models_namespace_catalog import NamespaceRegisterOntologyInput
    from server.identity.app.namespace_ontology import handle_namespace_register_ontology

    fields.setdefault("kind", "entity_type")
    return await handle_namespace_register_ontology(
        NamespaceRegisterOntologyInput(org=ORG, namespace=ns, **fields)
    )


async def _listed(ns: str) -> list[Any]:
    from server.identity.api.models_namespace_catalog import NamespaceListOntologyInput
    from server.identity.app.namespace_ontology import handle_namespace_list_ontology

    out = await handle_namespace_list_ontology(
        NamespaceListOntologyInput(org=ORG, namespace=ns, kind="entity_type", names=["Customers"])
    )
    return out.entries


def _row(ch_client: Any, ns: str) -> dict[str, Any]:
    result = ch_client.query(
        "SELECT * FROM loom.namespace_ontology FINAL WHERE org = {org:String} "
        "AND namespace = {ns:String} AND kind = 'entity_type' AND name = 'customer'",
        parameters={"org": ORG, "ns": ns},
    )
    [row] = [dict(zip(result.column_names, r, strict=True)) for r in result.result_rows]
    return row


async def test_a_register_resolves_its_refs_and_stores_the_whole_row(
    indexed: _Indexed, ch_client: Any
) -> None:
    ns = f"vocab-{uuid.uuid4().hex[:8]}"
    refs = [
        f"{indexed.name}:models/customer.py#Customer.save",
        f"{indexed.name}:models/customer.py",
    ]
    with _admin(ns, indexed.trunk):
        out = await _register(
            ns,
            name="customer",
            description="A paying account.",
            usage_notes="Excludes test accounts (is_test).",
            code_refs=refs,
            aliases=["client"],
        )
        [listed] = await _listed(ns)
    declared = [
        f"{indexed.rid}:models/customer.py#Customer.save",
        f"{indexed.rid}:models/customer.py",
    ]
    row = _row(ch_client, ns)
    assert {k: v for k, v in row.items() if k not in ("created_at", "updated_at", "version")} == {
        "org": ORG,
        "namespace": ns,
        "kind": "entity_type",
        "name": "customer",
        "status": "accepted",
        "description": "A paying account.",
        "cardinality": "",
        "created_by": "it@example.com",
        "inverse": "",
        "direction": "",
        "authority_class": "",
        "from_types": [],
        "to_types": [],
        "attributes": "[]",
        "aliases": ["client"],
        "usage_notes": "Excludes test accounts (is_test).",
        "code_refs": declared,
        "transitive": 0,
        "ever_accepted": 1,
    }
    assert row["created_at"] == row["updated_at"]
    for entry in (out.entry, listed):
        assert (entry.code_refs, entry.code_refs_declared, entry.code_refs_hidden) == (
            refs,
            declared,
            0,
        )
        assert entry.aliases == ["client"] and not entry.rejected


async def test_a_reader_without_the_repository_sees_a_count_and_keeps_the_refs(
    indexed: _Indexed, ch_client: Any
) -> None:
    ns = f"vocab-{uuid.uuid4().hex[:8]}"
    ref = f"{indexed.name}:models/customer.py#Customer"
    with _admin(ns, indexed.trunk):
        await _register(ns, name="customer", code_refs=[ref])
    with _admin(ns):
        [listed] = await _listed(ns)
        assert (listed.code_refs, listed.code_refs_declared, listed.code_refs_hidden) == (
            [],
            [],
            1,
        )
        assert indexed.name not in listed.model_dump_json()
        # Notes alone, then a clear of the refs this writer reads: the hidden ref stays.
        await _register(ns, name="customer", usage_notes="Net of tax.")
        await _register(ns, name="customer", code_refs=[])
    row = _row(ch_client, ns)
    assert (row["usage_notes"], row["code_refs"]) == (
        "Net of tax.",
        [f"{indexed.rid}:models/customer.py#Customer"],
    )


async def test_a_ref_the_index_or_the_writer_cannot_reach_is_refused(
    indexed: _Indexed, ch_client: Any
) -> None:
    from server.core.errors import ValidationError

    ns = f"vocab-{uuid.uuid4().hex[:8]}"
    with _admin(ns, indexed.trunk), pytest.raises(ValidationError) as refused:
        await _register(ns, name="customer", code_refs=[f"{indexed.name}:models/customer.py#save"])
    assert refused.value.extra["reason"] == "ref_symbol_ambiguous"
    # The index's qualified names, which a ref may name exactly.
    assert refused.value.extra["names"] == [
        "models.customer::Customer::save",
        "models.customer::Account::save",
    ]
    with _admin(ns, indexed.trunk), pytest.raises(ValidationError) as refused:
        await _register(
            ns, name="customer", code_refs=[f"{indexed.name}:models/customer.py#Custmer"]
        )
    assert refused.value.extra["reason"] == "ref_symbol_missing"
    assert refused.value.extra["names"][0] == "Customer"
    with _admin(ns), pytest.raises(ValidationError) as hidden:
        await _register(ns, name="customer", code_refs=[f"{indexed.name}:models/customer.py"])
    with _admin(ns), pytest.raises(ValidationError) as unknown:
        await _register(ns, name="customer", code_refs=["acme/nothing:models/customer.py"])
    assert hidden.value.extra["reason"] == unknown.value.extra["reason"] == "ref_repository_unknown"
    assert hidden.value.message.replace(indexed.name, "R") == unknown.value.message.replace(
        "acme/nothing", "R"
    )
    result = ch_client.query(
        "SELECT count() FROM loom.namespace_ontology WHERE org = {org:String} "
        "AND namespace = {ns:String}",
        parameters={"org": ORG, "ns": ns},
    )
    assert result.result_rows == [(0,)]


NOTES = "Excludes test accounts, which carry is_test."
DEFINED = "A paying account, net of refunds."
QUERY = "which customer pays the most"


@dataclasses.dataclass
class _Told:
    """What one reader is told of the namespace's vocabulary."""

    tried: str  # the try's line for QUERY
    pack: Any  # a task pack for QUERY
    tight: Any  # the same with the vocabulary section at its least
    manifest: Any  # a startup pack's manifest


async def _told(ns: str) -> _Told:
    from server.identity.api.models_ontology_try import NamespaceTryOntologyInput
    from server.identity.app.namespace_ontology_try import handle_namespace_try_ontology
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack

    tried = await handle_namespace_try_ontology(
        NamespaceTryOntologyInput(org=ORG, namespace=ns, prompt=QUERY)
    )
    [matched] = tried.matched
    pack = {"org": ORG, "namespace": ns, "agent": "a"}
    tight = {"vocabulary": 40}  # read as the least, 80 tokens
    startup = ContextPackInput(**pack, mode="startup", vocabulary_manifest=True)
    return _Told(
        matched.line,
        await handle_context_pack(ContextPackInput(**pack, query=QUERY)),
        await handle_context_pack(
            ContextPackInput(**pack, query=QUERY, section_token_budgets=tight)
        ),
        (await handle_context_pack(startup)).vocabulary_manifest,
    )


async def _govern(ns: str, key: str, value: dict[str, Any]) -> None:
    """`value` saved under `key` for the whole namespace and promoted: a governed
    definition."""
    from server.memory.api.models_crud import MemoryGetInput, MemorySetInput
    from server.memory.api.models_lifecycle import MemoryPromoteInput
    from server.memory.app.handlers import handle_memory_get
    from server.memory.app.promote import handle_memory_promote
    from server.memory.app.write import handle_memory_set

    row = {"org": ORG, "namespace": ns, "agent": "-", "memory_key": key}
    await handle_memory_set(MemorySetInput(**row, value=value, memory_type="definition"))
    got = await handle_memory_get(MemoryGetInput(**row))
    await handle_memory_promote(MemoryPromoteInput(**row, approved_sha256=got.content_sha256))


async def test_each_reader_is_told_only_the_refs_it_may_read(
    indexed: _Indexed, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A term with refs into the repository, and a governed definition of it. A reader of
    the repository gets the refs in the try's line, the pack's (as a count when the
    section is tight) and the manifest's, with their file under `paths`, and the pack
    leaves the definition out (R3.8). A reader without the repository gets the same
    notes with no Code part and no path, and the definition in place of the line."""
    from server.memory.app import context_pack
    from server.settings import settings

    # In-process, a first pack's imports can hold the loop past the term leg's wait and
    # the memories' wait for the vocabulary plan.
    monkeypatch.setattr(settings, "memory_term_leg_wait_ms", 30_000)
    monkeypatch.setattr(context_pack, "_VOCABULARY_WAIT_S", 30.0)
    ns = f"vocab-{uuid.uuid4().hex[:8]}"
    symbols = ("Customer", "Customer.save", "Account", "Account.save")
    refs = [f"{indexed.name}:models/customer.py#{symbol}" for symbol in symbols]
    with _admin(ns, indexed.trunk):
        await _register(ns, name="customer", usage_notes=NOTES, code_refs=refs)
        await _govern(ns, "definition/customer", {"term": "customer", "body": DEFINED})
        reader = await _told(ns)
    with _admin(ns):
        blind = await _told(ns)
    notes = f"customer. Notes: {NOTES}"
    full = f"{notes} Code: {', '.join(refs[:3])}, +1 more"

    assert reader.tried == full
    assert reader.pack.sections["vocabulary"].endswith(f"\n- {full}")
    assert DEFINED not in reader.pack.rendered
    assert reader.tight.sections["vocabulary"].endswith(
        f"\n- {notes} Code: 4 refs; read them with loom_op "
        '{"op": "namespace.list_ontology", "arguments": {"names": ["customer"]}}'
    )
    [entry] = reader.manifest.entries
    assert (entry.line, entry.has_refs, entry.file_line) == (full, True, notes)
    assert reader.manifest.paths == {f"{indexed.rid}:models/customer.py": [0]}

    assert blind.tried == notes
    for pack in (blind.pack, blind.tight):
        assert DEFINED in pack.sections["memories"] and "vocabulary" not in pack.sections
        assert pack.section_meta["vocabulary"]["shadowed"] == [
            {"id": "entity_type/customer", "by": f"memory:{ns}/definition/customer", "line": notes}
        ]
    [entry] = blind.manifest.entries
    assert (entry.line, entry.has_refs, entry.file_line) == (notes, False, "")
    assert blind.manifest.paths == {}
    assert indexed.rid not in blind.manifest.model_dump_json()
