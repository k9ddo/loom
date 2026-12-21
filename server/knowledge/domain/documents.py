"""Document values the knowledge handlers and the download route share."""

from __future__ import annotations

import re

# The most hits a search request may name: the maximum of `search_top_k_max`, which bounds
# each call at run time, so every build accepts the same requests.
SEARCH_TOP_K_WIRE_MAX = 500  # not a setting: the wire bound of the search ops' top_k


def text_download_filename(title: str, source_uri: str) -> str:
    """The file name a text-only document downloads under: a slug of the title, else of the
    last `source_uri` segment, with `.md`.

    ASCII letters, digits, `.`, `_` and `-` survive; every other run becomes
    one `-`. An existing `.md` suffix is kept rather than doubled; a title
    and URI that yield nothing fall back to `document.md`."""
    segment = source_uri.rstrip("/").rsplit("/", 1)[-1]
    for candidate in (title, segment):
        slug = re.sub(r"[^A-Za-z0-9._-]+", "-", candidate).strip("-._")[:80]
        if slug:
            return slug if slug.lower().endswith(".md") else f"{slug}.md"
    return "document.md"
