# ADR 0001: Engine-agnostic core behind a small port

**Status:** accepted

## Context

Data platforms change engines more often than they change business rules: Synapse to
Fabric, Hadoop to Databricks, Spark to DuckDB for small workloads. When transformations,
quality rules and merge logic are written in an engine's API, every migration is a rewrite.

## Decision

- Business logic lives in **YAML contracts** (schema, keys, checks, docs) and **plain SQL**
  models. Quality checks are compiled to SQL from the contract.
- Engines implement one `Engine` Protocol (`engines/base.py`). Only operations whose syntax
  really differs get a method: JSON extraction, row hashing, deduplication, MERGE, table
  maintenance. Everything else goes through `sql()`.
- Two adapters ship: **Polars + delta-rs** and **PySpark + Delta Lake**. Both read and
  write the same Delta format.
- The **hash specification** lives in the core (`core/hashing.py`), with a pure-Python
  reference. Each engine must reproduce it byte for byte, so a table written by one engine
  can be merged by the other without every row looking changed.

## Consequences

- The test suite is parametrised over engines; a new adapter is accepted when the suite
  passes unchanged.
- SQL models are restricted to the dialect both engines share (CTEs, joins, window
  functions, `CASE`, standard casts).
- Polars runs the daily refresh in a GitHub runner in seconds; Spark is there for volume
  and for platforms where it is the runtime (Fabric, Databricks).
