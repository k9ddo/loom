-- The Postgres copies `loom instance absorb` committed here (server/cli/consolidate_pg.py;
-- docs/architecture/deployment-moves.md#absorbing-an-installation), one row an absorb,
-- written in the copy's own transaction: the orgs it brought, the bot names other orgs
-- held here, whose source bots it left out, and, for each carried table, the source's
-- rows of them it brought when it copied, as [count, sum of row hashes]. A later
-- last pass of the same absorb compares the source with this row alone: once the copy
-- commits the orgs are served here, and this deployment's rows of them change while the
-- stopped source's must not. No content: org and bot names, counts and hash sums.
CREATE TABLE IF NOT EXISTS loom.absorb_copies (
    absorb_id text COLLATE "C" PRIMARY KEY,
    orgs text[] NOT NULL,
    held_bots text[] NOT NULL,
    tallies jsonb NOT NULL,
    copied_at timestamptz NOT NULL DEFAULT now()
);
