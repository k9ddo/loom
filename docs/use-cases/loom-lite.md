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
- **A local embedder**, with no key. Extracting memories from conversations still needs an LLM key, or a local model. Without one, agents can store and search what they write.
- **The fast code tier**, once a repository is added. The compiler tiers are off: Lite installs no SCIP producer. [Defaults](../architecture/loom-lite.md#defaults).
- **Workers in that one process.** Background workers default on. Replica count above 1, a cell, and Postgres as the memory authority are refused.

Python 3.12 or 3.13, and at least 4 GiB, are the design's floor. Platforms and backup are in the [package README](https://github.com/ClickHouse/loom/blob/main/lite/README.md) and [backup](../operations/backup-and-recovery.md#loom-lite).

## Moving to the full server

Stop Lite, then move its whole data directory onto a ClickHouse server with `clickhouse-loom-lite --move` (`loom lite --move` with the `loom` CLI), under Lite's own settings and key. Every row moves, the code index included. It is a dry run until `--apply`, and `--to-postgres DSN` moves straight to ClickHouse with the Postgres memory authority:

```bash
LOOM_MOVE_CH_PASSWORD=... \
  clickhouse-loom-lite --move --to-clickhouse https://default@abc123.us-east-1.aws.clickhouse.cloud --apply
```

At the end the move prints the settings that start Loom on the target in place of Lite's ([moving a deployment](../operations/deployment-moves.md#loom-lite-to-a-clickhouse-server)). To join a deployment that already serves other teams, move onto that deployment's type first, then merge the moved one in there. Deployments merge only within one type, so `clickhouse-loom-lite --export --out DIR`, which writes Lite's orgs into a bundle, is for another Loom Lite ([moving orgs into another deployment](../operations/consolidation.md)).
