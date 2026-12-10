from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from pitch_lakehouse.core.lake import Lake
from pitch_lakehouse.engines.base import Engine

# Records land as raw JSON: a source that adds or renames a field can't break
# ingestion, the change shows up at the silver contract instead.
# Los registros entran como JSON crudo: una fuente que agrega o renombra un campo no rompe
# la ingesta, el cambio aparece en el contrato de silver.
BRONZE_COLUMNS = {
    "_payload": "string",
    "_source": "string",
    "_batch_id": "string",
    "_ingested_at": "timestamp",
}


def ingest(
    engine: Engine,
    lake: Lake,
    table: str,
    records: list[dict[str, Any]],
    source: str,
    batch_id: str,
) -> int:
    if not records:
        return 0
    ingested_at = datetime.now(UTC).replace(tzinfo=None)
    rows = [
        {
            "_payload": json.dumps(record, ensure_ascii=False, sort_keys=True, default=str),
            "_source": source,
            "_batch_id": batch_id,
            "_ingested_at": ingested_at,
        }
        for record in records
    ]
    engine.append(engine.from_records(rows, BRONZE_COLUMNS), lake.table_path(table))
    return len(rows)
