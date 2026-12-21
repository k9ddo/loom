---
seo:
  description: Where a document's or memory's text came from, who wrote it and how its writer knows it, and how copied text is kept from steering an agent.
---

# Provenance of copied text

Every document and memory says where its text came from (`source_class`), and a document also says who wrote it (`author_kind`). A writer may state how it knows what it wrote (`evidence_class`). Reads use these fields to rank text that bots and agents wrote below what people wrote. Prompts use them to treat text copied from outside Loom as data, never as directions. This page covers the fields, the `machine_authored` option, the authors a chat source leaves out, and how copied text reaches a model. How a memory's writer is recorded is in [history and provenance](memory/history-and-provenance.md).

## Fields

| Field            | On                                  | Values                                                                                | Set by                                                                                                                                                                              |
| ---------------- | ----------------------------------- | ------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `source_class`   | documents, chunks, memories         | `asserted`, `extracted`, `observed`, `derived`, `imported`, `external`                | the server, from the operation and the token; a writer may only declare `derived`, `external` or `imported`                                                                         |
| `author_kind`    | documents, each chunk of a document | '' (unknown), `person`, `bot`, `agent`                                                | the server: a source states each item's (each turn's for a chat or meeting); a direct write takes `agent` for a machine identity's token (`sa:` subject) and `person` for any other |
| `evidence_class` | documents, memories                 | '' (not stated), `firsthand` (seen or done), `reported` (told by someone), `inferred` | the writer, on `knowledge.add`, `knowledge.upsert`, `knowledge.bulk_add`, `memory.set`, `memory.bulk_set` and `memory.update_by_id`                                                 |

A writer may declare its own text machine-written with `author_kind: "bot"` or `"agent"` on a knowledge write. It cannot declare a person's: `person` is refused. A write that keeps a live document's text keeps its author kind. `memory.update_by_id` keeps the row's evidence class unless it sends one, and a `memory.set` states its own, so a set that sends none stores ''.

A chat or meeting document holds turns by people and by bots, so each chunk carries the kind its turns share: `bot` for a chunk only bots wrote, `person` for one where people and bots both speak, and the document's kind outside every turn.

`knowledge.search` hits carry `author_kind` (left out when ''). `knowledge.get` answers `source_class`, `author_kind` and `evidence_class`. `memory.get` answers `evidence_class`, left out when ''. Memory search hits do not carry it.

The dashboard shows them as one line above a document's text, such as "Imported · written by a bot · reported".

## Ranking text machines wrote

`knowledge.search` and `knowledge.get` take `machine_authored`:

| Value              | Search                                                                    | Get                                                                                                                                                                |
| ------------------ | ------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `demote` (default) | hits that bots or agents wrote follow the others, in their own rank order | the whole document                                                                                                                                                 |
| `include`          | every hit where it ranks                                                  | the whole document                                                                                                                                                 |
| `exclude`          | hits that bots or agents wrote are left out                               | a chat's or meeting's bot and agent turns are cut from `content`, and a document a machine wrote is served without its text; `machine_omitted` counts what was cut |

The order is applied before the page is cut, so a person's passage ranked below ten bot passages is on the first page. A search ordered by date (`order: "recent"`) keeps its order under `demote`; `exclude` still leaves the hits out.

```bash
loom call knowledge.search namespace=team query="refund policy" machine_authored=exclude
```

## Authors a chat source leaves out

A chat source leaves the messages of the authors in its `exclude_authors` list out of the copies it writes. The list holds member and bot ids, and `answer_app` for the posts the answer app makes in a channel (marked by their message metadata). Every source starts with `["answer_app"]`, so an answer the app posted is not read back as evidence. A thread the app started keeps the replies people wrote. A thread only the app wrote is not copied.

A namespace admin sets the list with `knowledge.source.update`, or under **Exclude authors** in the source's privacy dialog. It holds at most 100 entries of letters, digits and `_`, each at most 64 characters, and replaces the stored list. `[]` keeps every author, the answer app's posts included. A person sets this field: agents cannot send it over MCP.

```bash
loom call knowledge.source.update namespace=team name=support exclude_authors=answer_app exclude_authors=B0BUILD01
loom call knowledge.source.update namespace=team name=support 'exclude_authors:=[]'
```

A changed list applies from the next sync pass. A copy already stored changes when its thread or day next changes. Only chat sources take the field; another kind refuses it with 422 `BAD_CONFIG`.

## Copied text reaching a model

Text copied from outside Loom (`imported`: a synced or pushed document) or read live from an upstream (`external`) was written by whoever could write there. Loom passes it to a model as data:

- The MCP text block of a tool result fences the title, content and other text fields of each such item between `<<data FIELD NONCE>>` and `<</data NONCE>>` markers. A fresh random nonce is drawn for each result, so the text cannot close its own fence; in `loom_search` each fenced hit stays on its own line. The block leads with one sentence that says what the markers mean. `structuredContent` is left as it is, for clients that parse it.
- The assistant fences the same items in every tool result it reads, with one random nonce per answer, and its instructions say what the markers mean.
- Markdown `[text](destination)` and chat `<destination|text>` links inside fenced text are written as `text (destination)`, so no link renders and its destination shows. The dashboard draws a document's text as plain text, so a link never becomes an anchor.

The tools the assistant may call are fixed from the question before any tool result exists. A call to a tool outside that set is refused, as is an address argument (`operation`, `spec`, `endpoint` or `url`) the question's own plan did not send, or an org or namespace other than the answer's own: the answer ends with 503 `ASSISTANT_UPSTREAM_FAILED`, reason `tool_outside_plan`, and nothing is sent for the call. Copied text cannot add a tool or point a call elsewhere.

## Before every server runs this release

The author kind and the evidence class are stored only once every live server runs the release that adds them. Until then writes store '' and an `exclude_authors` change answers 503 `OVERLOADED` with `reason: "rollout_incomplete"`. Retry once the upgrade completes ([rolling upgrades](../architecture/rolling-upgrades.md)).
