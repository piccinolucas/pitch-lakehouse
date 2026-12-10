# pitch-lakehouse

A medallion lakehouse (bronze, silver, gold on Delta Lake) for football event data.
Schemas, keys and quality rules live in YAML contracts; transformations are plain SQL;
the engine is an adapter. The same test suite runs on Polars + delta-rs and on
PySpark + Delta Lake.

[![CI](https://github.com/piccinolucas/pitch-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/piccinolucas/pitch-lakehouse/actions/workflows/ci.yml)

<img src="docs/img/shot_map_final.png" alt="Shot map of the 2022 World Cup final, built from the gold layer" width="860">

## Architecture

```mermaid
flowchart LR
    SB[StatsBomb Open Data] --> B[(Bronze<br/>raw JSON + lineage)]
    FD[football-data.org API] --> B
    B -->|parse · check · dedupe · hash · MERGE| S[(Silver)]
    B -.->|rows that fail a row check| DL[(Dead-letter)]
    S -->|SQL models| G[(Gold)]
    G --> MCP[MCP server, read-only]
    G --> IMG[README charts]
    S -.-> OPS[(Run log)]
    G -.-> OPS
```

## How it works

- **Bronze** stores every source record as a JSON string with `_batch_id` and
  `_ingested_at`. A source that adds or renames a field doesn't break ingestion; the
  change shows up at the silver contract.
- **Silver** parses the JSON into the contract's types. A value that fails the cast
  becomes NULL and is caught by a row check. Rows that fail a row check go to
  `_deadletter/<table>` with the name of the rule. The rest are deduplicated on the
  contract keys, hashed (SHA-256 of the business columns) and merged: a matched row is
  only updated when its hash changed, so re-running a batch writes nothing.
- **Dataset checks** (`unique`, `relationship`, `not_null` with a tolerance,
  `accepted_values`, `row_count_min`) run on the whole batch before any write. One
  failure blocks the table, dead-letter included. Row counts are reconciled before and
  after the MERGE.
- **Gold** models are SQL files in [`models/`](src/pitch_lakehouse/models), rebuilt in
  one overwrite commit per run and checked against their own contracts.
- **Engines** implement the small port in
  [`engines/base.py`](src/pitch_lakehouse/engines/base.py). Only JSON extraction,
  hashing, deduplication, MERGE and table maintenance differ per engine; the rest goes
  through SQL both engines understand. The hash spec in
  [`core/hashing.py`](src/pitch_lakehouse/core/hashing.py) has a pure-Python reference
  that both engines are tested against.
- **Run log**: one row per table per run in `_ops/run_log`, a Delta table in the lake.

## What the real data taught me

Two quirks in the 2022 World Cup data shaped the models:

- **Same `player_id`, two names.** StatsBomb spells Phil Foden as "Phil Foden" in some
  matches and "Philip Foden" in others (`player_id` 4354). Grouping shots by name would
  publish him twice, and the `unique(player_id, team)` check on `gold.player_shooting`
  blocks that. I took names out of the key: `silver.players` comes from lineups and
  names are attributes.
- **A team that never shot.** Costa Rica took zero shots against Spain (7-0). A model
  built from shots drops that row, so I build `gold.team_xg_by_match` from matches and
  a team without shots gets zeros.

<img src="docs/img/finishing_vs_xg.png" alt="Goals versus expected goals for the top 10 players by xG" width="760">

## Quick start

```bash
pip install -e ".[dev,mcp]"

# offline, with the test fixtures
pitch run --statsbomb 43:106 --fixtures tests/fixtures

# the full 2022 World Cup: downloads 64 matches from StatsBomb's GitHub
pitch run --statsbomb 43:106

# a league from football-data.org, loaded incrementally (free token)
export FOOTBALL_DATA_TOKEN=...
pitch run --football-data PD

# same pipeline on Spark (Java 17)
pip install -e ".[spark]"
pitch --engine spark run --statsbomb 43:106

# compact, Z-order and vacuum every table
pitch maintain --retention-hours 168
```

With Docker: `docker build -t pitch . && docker run --rm -v "$PWD/lake:/app/lake" pitch`.

Report from `pitch run --statsbomb 43:106` on Polars, empty lake (2026-12-10):

| Status | Table | Engine | In | Inserted | Updated | Unchanged | Rejected | Dupes | Time (s) |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| skipped | `silver.fd_matches` | polars | 0 | 0 | 0 | 0 | 0 | 0 | 0.001 |
| success | `silver.matches` | polars | 64 | 64 | 0 | 0 | 0 | 0 | 0.228 |
| success | `silver.players` | polars | 3244 | 829 | 0 | 0 | 0 | 2415 | 0.043 |
| success | `silver.shots` | polars | 1494 | 1494 | 0 | 0 | 0 | 0 | 0.106 |
| skipped | `gold.league_table` | polars | 0 | 0 | 0 | 0 | 0 | 0 | 0.0 |
| success | `gold.player_shooting` | polars | 428 | 428 | 0 | 0 | 0 | 0 | 0.078 |
| success | `gold.shot_map` | polars | 1453 | 1453 | 0 | 0 | 0 | 0 | 0.048 |
| success | `gold.team_xg_by_match` | polars | 128 | 128 | 0 | 0 | 0 | 0 | 0.058 |

`silver.players` gets 3244 lineup rows (one per player per match) and keeps 829
players. Running the same command again reports 0 inserted and 0 updated in every
silver table.

## Querying gold over MCP

`pitch mcp` serves the gold layer to any MCP client, e.g. Claude Desktop:

```json
{
  "mcpServers": {
    "pitch-lakehouse": {
      "command": "pitch",
      "args": ["--lake", "/absolute/path/to/lake", "mcp"]
    }
  }
}
```

Three tools: `list_tables`, `describe_table` (descriptions come from the contracts) and
`query`. Only gold tables are registered and only a single `SELECT`/`WITH` statement is
accepted, so silver, bronze and the ops tables can't be reached. For example:

```sql
SELECT player, goals, xg, goals_minus_xg FROM player_shooting ORDER BY goals_minus_xg DESC LIMIT 1
-- Kylian Mbappé | 8 | 4.233 | 3.767
```

## Design decisions

1. [Engine-agnostic core behind a small port](docs/adr/0001-engine-agnostic-core.md)
2. [Quality gates, dead-letter and reconciliation](docs/adr/0002-quality-gates-and-dead-letter.md)
3. [Incremental MERGE with row-hash change detection](docs/adr/0003-incremental-merge.md)

## Project layout

```
src/pitch_lakehouse/
├── contracts/     YAML contracts, one per silver and gold table
├── models/        gold models in SQL
├── core/          contract parsing, hashing, quality checks, schema, lake paths, run log
├── engines/       the port + Polars and Spark adapters
├── sources/       StatsBomb and football-data.org clients
├── pipeline/      bronze, silver, gold and the runner
├── mcp_server.py
└── cli.py         pitch run | maintain | mcp
tests/             one suite, parametrised over engines
scripts/           README charts, rendered from gold
docs/adr/          design decisions
```

## Roadmap

- Public dashboard (Evidence.dev on GitHub Pages) fed by the gold layer
- Event-level models from StatsBomb events: pass networks, pressure maps

## Data and licence

Event data: [StatsBomb Open Data](https://github.com/statsbomb/open-data), under their
user agreement; credit StatsBomb when you publish anything built from it. Fixtures and
results: [football-data.org](https://www.football-data.org). Code: MIT.
