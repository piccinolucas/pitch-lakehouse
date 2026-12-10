# ADR 0002: Quality gates, dead-letter and reconciliation

**Status:** accepted

## Context

Two kinds of bad data need opposite treatment. One bad row (an xG of 1.7, a shot with no
location) should not stop a load of 1,500 good ones. A broken batch (duplicated keys,
shots of matches that don't exist, a column that vanished) must not reach consumers at all.

## Decision

- **Row checks** (`row_checks` in the contract) are SQL predicates. Rows that fail go to
  `_deadletter/<table>` with `_reject_reason` naming the first rule they broke. A NULL
  result counts as failure: a contract states explicitly when NULL is acceptable.
- **Dataset checks** (`unique`, `not_null` with a tolerated ratio, `relationship`,
  `accepted_values`, `row_count_min`) run on the whole batch before any write. One failure
  raises `QualityGateError` and nothing is written, dead-letter included.
- **Reconciliation** after routing and after MERGE: bronze rows = valid + rejected, and
  rows sent to MERGE = inserted + updated + unchanged as reported by the Delta log.
- Bronze stores raw JSON, so a type change in a source (xG sent as text) becomes NULL at
  the cast and is caught by a row check instead of breaking ingestion.

## Consequences

- Every rejected row can be explained and replayed from bronze.
- Gates sometimes block on real-world quirks (see the README: a player with two
  spellings). The fix then goes into the model, not into a looser check.
