# ADR 0003: Incremental MERGE with row-hash change detection

**Status:** accepted

## Context

The football-data.org source changes after the fact: postponed matches, corrected scores,
status updates hours later. Full reloads hide those changes in the Delta history and
rewrite unchanged files; blind upserts rewrite every matched row on every run.

## Decision

- Each silver row carries `_row_hash`, a SHA-256 of its business columns in canonical form.
- Silver is written with `MERGE` on the contract keys:
  `WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE`,
  `WHEN NOT MATCHED THEN INSERT`.
- Within a batch, duplicates are removed before the MERGE (latest `_ingested_at` wins).
- The API is read from `watermark - 3 days` to today; the overlap is cheap because
  unchanged rows are skipped by the hash condition.
- Gold tables are small aggregates and are rebuilt with a single overwrite commit.

## Consequences

- Re-running any batch is a no-op (tested: second run = 0 inserted, 0 updated).
- `_batch_id` on each silver row points at the batch that last changed it: lineage per row.
- Hash parity across engines is part of the contract (ADR 0001).
