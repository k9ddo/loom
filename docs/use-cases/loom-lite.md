---
title: "ClickHouse Loom: a local memory server with no Docker"
description: ClickHouse Loom for one person on one machine, with no Docker and no separate database. The package is not on PyPI yet.
seo:
  title: "ClickHouse Loom: a local memory server with no Docker"
---

# ClickHouse Loom: a local memory server with no Docker

ClickHouse Loom Lite is the local memory server for one person on one machine, with no Docker and no separate database to run.

## Short answer

Use it when every coding-agent session on that machine should share memory linked to code, a code index, document search, decision records and run history, and you do not want a database container. A team runs the [full server](self-hosted-clickhouse.md).

The package is not on PyPI yet. It is coming soon: it is published only once the engine release it pins is on PyPI. Until then, run the [full server](../getting-started/quickstart.md). The design is in [Loom Lite](../architecture/loom-lite.md) and the [package README](https://github.com/ClickHouse/loom/blob/main/lite/README.md).

There is no published benchmark of Lite as a separate system. The numbers on the [results](../benchmarks/results.md) page are runs of the server.

## When not to pick ClickHouse Loom

Do not pick Loom Lite for a team or more than one process. It binds `127.0.0.1`, refuses a replica count above 1, and a second process cannot open the same data directory. The package is not on PyPI yet. A team runs the [full server](self-hosted-clickhouse.md).

<script type="application/ld+json">
{
  "@context": "https://schema.org",
  "@type": "FAQPage",
  "mainEntity": [
    {
      "@type": "Question",
      "name": "How do I run ClickHouse Loom on one machine with no Docker?",
      "acceptedAnswer": {
        "@type": "Answer",
        "text": "Use it when every coding-agent session on that machine should share memory linked to code, a code index, document search, decision records and run history, and you do not want a database container. A team runs the full server. The package is not on PyPI yet. It is coming soon: it is published only once the engine release it pins is on PyPI. Until then, run the full server. The design is in Loom Lite and the package README. There is no published benchmark of Lite as a separate system. The numbers on the results page are runs of the server."
      }
    },
    {
      "@type": "Question",
      "name": "When not to pick ClickHouse Loom?",
      "acceptedAnswer": {
        "@type": "Answer",
        "text": "Do not pick Loom Lite for a team or more than one process. It binds 127.0.0.1, refuses a replica count above 1, and a second process cannot open the same data directory. The package is not on PyPI yet. A team runs the full server."
      }
    }
  ]
}
</script>

## What it is designed to include

- **One user, one process.** The engine runs inside the server (`LOOM_STORAGE=chdb`). It binds `127.0.0.1`. Sign-in is off unless you turn it on. A second process cannot open the same data directory. Data stays in `~/.loom/lite`.
- **The same jobs as the server:** memory linked to code, the code index, document search, decision records and run history, over HTTP and MCP, plus the dashboard.
- **A local embedder**, with no key. Extracting memories from conversations still needs an LLM key, or a local model: a first start on a terminal offers the Ollama running on the machine, and `--local-llm ollama` sets it. Without one, agents can store and search what they write.
- **The fast code tier**, once a repository is added. The compiler tiers are off: Lite installs no SCIP producer. [Defaults](../architecture/loom-lite.md#defaults).
- **Workers in that one process.** Background workers default on. Replica count above 1, a cell, and Postgres as the memory authority are refused.

Python 3.12 or 3.13, and at least 4 GiB, are the design's floor. Platforms and backup are in the [package README](https://github.com/ClickHouse/loom/blob/main/lite/README.md) and [backup](../operations/backup-and-recovery.md#loom-lite).

## Moving to the full server

Live memories, and documents with their originals, move from Loom Lite to the full server with `loom instance export` and `loom instance import`. Run the export with Lite stopped, under Lite's settings (`LOOM_STORAGE=chdb`, `LOOM_CHDB_PATH`, and `LOOM_ENV_FILE` for the data directory's `loom.env`), as a [restore](../operations/backup-and-recovery.md#restoring-lite) does for other commands on that directory. It writes the selected orgs into a new or empty directory:

```bash
loom instance export --org <org> --out ./loom-bundle
```

Repeat `--org` for another org. `--namespace` exports that memory namespace, and the accounts that own it or hold grants on it, instead of every memory namespace of the org (repeat it for another). On the full server, the import prints a plan and writes nothing until `--apply` and `--expect-plan` name the digest the plan printed:

```bash
loom instance import --bundle ./loom-bundle
loom instance import --bundle ./loom-bundle --apply --expect-plan <digest>
```

The full server embeds the memories and documents it imports. The code index stays behind. Register the repositories the manifest lists, and the full server indexes them again. The flags, the map file and everything else the bundle leaves behind are in [moving orgs into another deployment](../operations/consolidation.md).
