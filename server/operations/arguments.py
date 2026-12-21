"""The top-level names a call of an operation may carry.

Two readers need one answer. The transports name a key the op's model has no field for
(`server.transport.arg_check`), and `skill.check` reports an example call that passes
one (`server.identity.app.skills`). The definition lives here, below both, because an
`app` module may not import the transport. `PerItemInput` is the field every content
read but a rendered block takes (`server.operations.content.CENSUS`).
"""

from __future__ import annotations

from functools import lru_cache
from typing import Any, Literal

from pydantic import AliasChoices, AliasPath, BaseModel, Field

from server.operations.base import MCP_HIDDEN

# Keys the transports read off the raw arguments themselves (consumer,
# traffic class, explain for the MCP lean shape, and the idempotency key MCP
# pops before validation). Never "ignored".
TRANSPORT_KEYS: frozenset[str] = frozenset(
    {"consumer", "traffic_class", "explain", "_idempotency_key", "idempotency_key"}
)
# The identity tuple (and the run a call joins). The SDKs and the dashboard client
# send it on every call whatever the op takes, so naming them on each answer
# would be noise, not a lost write.
IDENTITY_KEYS: frozenset[str] = frozenset(
    {"org", "namespace", "agent", "user_id", "session_id", "run_id"}
)


def _alias_names(alias: Any) -> list[str]:
    if isinstance(alias, str):
        return [alias]
    if isinstance(alias, AliasChoices):
        out: list[str] = []
        for choice in alias.choices:
            out.extend(_alias_names(choice))
        return out
    if isinstance(alias, AliasPath):
        first = alias.path[0] if alias.path else None
        return [first] if isinstance(first, str) else []
    return []


@lru_cache(maxsize=2048)
def known_fields(
    model: type[BaseModel], *, include_forbidden: bool = False
) -> frozenset[str] | None:
    """Every key `model` reads at the top level — field names and their
    aliases — or None when the model keeps extras itself (``extra='allow'``)
    or refuses them (``extra='forbid'``, unless ``include_forbidden`` is set),
    where nothing is silently lost."""
    extra = model.model_config.get("extra")
    if extra == "allow" or (extra == "forbid" and not include_forbidden):
        return None
    names: set[str] = set()
    for name, info in model.model_fields.items():
        names.add(name)
        names.update(_alias_names(info.alias))
        names.update(_alias_names(info.validation_alias))
    return frozenset(names)


class PerItemInput(BaseModel):
    # Per-item content (a mirrored document, a row derived from one): false serves none,
    # "own" the rows you wrote, true all your access admits; unset, your own rows on a
    # bulk read, none on a recall read, all your access admits on any other. The document
    # searches of `knowledge.search`, `search.query` and `context.pack` count what they
    # leave out in `applied`.
    include_per_item: bool | Literal["own"] | None = Field(
        default=None, json_schema_extra=MCP_HIDDEN
    )
