"""How a setting's value is shown in a listing, the audit and a refusal: a set secret by
its length, and every URL in its text as `***` after its `//`, at least up to its last
`@`. Apart from `server.core.settings_overrides`, which reads ClickHouse and Postgres, so
that a process that only shows values, such as Lite's supervisor, loads neither client.
"""

from __future__ import annotations

import json
import re
from typing import Any

from server.settings import Settings, settings
from server.settings._env import is_secret_field
from server.settings._live import to_json

# A URL's userinfo may end at any `@` after its `//`: one span runs to the next whitespace (a
# password may hold an unencoded `/`), the other to the next `/` (it may hold whitespace).
# Each is masked up to its last `@` and a refusal counts an `@` in either, so a display hides
# whatever a refusal catches, at times more than the userinfo. Each match consumes its span:
# both passes are linear.
_SPANS = (re.compile(r"(//)(\S*)"), re.compile(r"(//)([^/]*)"))


# What a display puts in place of a URL's text after its `//`, up to its last `@`.
_MASK = "***"


def _masked(m: re.Match[str]) -> str:
    slashes, span = m.group(1), m.group(2)
    at = span.rfind("@")
    return m.group(0) if at < 0 else f"{slashes}{_MASK}{span[at:]}"


def holds_masked_url(value: Any) -> bool:
    """Whether `value`, as `shown` gives it, hides a URL's text up to an `@`. No override
    holds such an `@` (`settings_overrides.check_field`), so the hidden text is a
    started-with value's."""
    return f"{_MASK}@" in str(value)


def has_url_at(value: Any) -> bool:
    """Whether a URL in `value` (its JSON text when not a string) holds an `@` after its
    `//`, within either span `_SPANS` masks, masked as `***@` or not. Such an `@` may end
    userinfo, though it need not (`http://host/v1?user=a@b`)."""
    text = value if isinstance(value, str) else json.dumps(value, default=str)
    return any("@" in m.group(2) for span in _SPANS for m in span.finditer(text))


def redacted(value: Any) -> Any:
    """`value` with every URL in its text shown as `***` after its `//`, at least up to its
    last `@` (`_SPANS`): a value from the environment may hold a credential, and a listing,
    the audit and a refusal show it. The second span reads what the first left, so it can
    mask past the `@` a refusal counts (`//a/b@c d@e/f` shows as `//***@e/f`)."""
    if isinstance(value, str):
        for span in _SPANS:
            value = span.sub(_masked, value)
        return value
    if isinstance(value, list):
        return [redacted(v) for v in value]
    if isinstance(value, dict):
        return {k: redacted(v) for k, v in value.items()}
    return value


def shown(name: str, value: Any) -> Any:
    """JSON for the listing and the audit; a set secret shows only its length
    (`Settings._mask`), a URL at least up to its last `@` as `***` (`redacted`)."""
    if is_secret_field(name):
        return settings._mask(name, value)
    return redacted(to_json(Settings, name, value))
