from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime

from pitch_lakehouse.core.lake import Lake
from pitch_lakehouse.engines.base import Engine

RUN_LOG_COLUMNS = {
    "run_id": "string",
    "table_name": "string",
    "layer": "string",
    "engine": "string",
    "status": "string",
    "rows_in": "int64",
    "inserted": "int64",
    "updated": "int64",
    "unchanged": "int64",
    "rejected": "int64",
    "duplicates": "int64",
    "message": "string",
    "started_at": "timestamp",
    "duration_s": "float64",
}


@dataclass
class TableRun:
    run_id: str
    table_name: str
    layer: str
    engine: str
    status: str = "success"
    rows_in: int = 0
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    rejected: int = 0
    duplicates: int = 0
    message: str = ""
    started_at: datetime = field(default_factory=lambda: datetime.now(UTC).replace(tzinfo=None))
    duration_s: float = 0.0

    def finish(self) -> TableRun:
        now = datetime.now(UTC).replace(tzinfo=None)
        self.duration_s = round((now - self.started_at).total_seconds(), 3)
        return self


def write_run_log(engine: Engine, lake: Lake, runs: list[TableRun]) -> None:
    if runs:
        engine.append(engine.from_records([asdict(r) for r in runs], RUN_LOG_COLUMNS), lake.run_log_path)


def markdown_report(runs: list[TableRun]) -> str:
    lines = [
        "| Status | Table | Engine | In | Inserted | Updated | Unchanged | Rejected | Dupes | Time (s) |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for run in runs:
        lines.append(
            f"| {run.status} | `{run.table_name}` | {run.engine} | {run.rows_in} "
            f"| {run.inserted} | {run.updated} | {run.unchanged} | {run.rejected} | {run.duplicates} "
            f"| {run.duration_s} |"
        )
    for run in runs:
        if run.status == "failed":
            lines.append(f"\n> **{run.table_name}**: {run.message}")
    return "\n".join(lines)
