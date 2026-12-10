from __future__ import annotations

from pitch_lakehouse.core.contracts import Contract
from pitch_lakehouse.core.errors import ReconciliationError
from pitch_lakehouse.core.hashing import HASH_COLUMN
from pitch_lakehouse.core.lake import Lake
from pitch_lakehouse.core.observability import TableRun
from pitch_lakehouse.core.quality import enforce, run_dataset_checks, split_valid_rejected
from pitch_lakehouse.core.schema import conform
from pitch_lakehouse.engines.base import Engine

LINEAGE = ("_batch_id", "_ingested_at")


# Gates and the first reconciliation run before any write: a blocked batch leaves
# both silver and dead-letter untouched.
# Los gates y la primera reconciliación corren antes de cualquier escritura: un lote
# bloqueado deja intactos silver y dead-letter.
def promote(engine: Engine, lake: Lake, contract: Contract, batch_id: str, run_id: str) -> TableRun:
    run = TableRun(run_id, contract.table, "silver", engine.name)
    bronze_path = lake.table_path(contract.source)
    if not engine.exists(bronze_path):
        run.status, run.message = "skipped", f"{contract.source} has no data yet"
        return run.finish()

    df_bronze = engine.sql(
        f"SELECT * FROM bronze WHERE _batch_id = '{batch_id}'", {"bronze": engine.read(bronze_path)}
    )
    run.rows_in = engine.count(df_bronze)
    if run.rows_in == 0:
        run.status, run.message = "skipped", f"batch {batch_id} is empty"
        return run.finish()

    df_typed = engine.parse_json(df_bronze, "_payload", contract.columns, keep=LINEAGE)
    df_valid, df_rejected = split_valid_rejected(engine, df_typed, contract)
    count_valid, run.rejected = engine.count(df_valid), engine.count(df_rejected)

    df_deduped = engine.deduplicate(df_valid, contract.keys, contract.order_by)
    run.duplicates = count_valid - engine.count(df_deduped)
    df_hashed = engine.with_row_hash(df_deduped, contract.columns)

    enforce(contract.table, run_dataset_checks(engine, df_hashed, contract, lake))

    if run.rows_in != count_valid + run.rejected:
        raise ReconciliationError(
            f"{contract.table}: bronze batch had {run.rows_in} rows, "
            f"routed {count_valid} valid + {run.rejected} rejected"
        )

    if run.rejected:
        engine.append(df_rejected, lake.deadletter_path(contract.table))

    df_out = conform(engine, df_hashed, contract, extra=(HASH_COLUMN, "_batch_id"))
    stats = engine.merge(df_out, lake.table_path(contract.table), contract.keys, contract.partition_by)
    run.inserted, run.updated, run.unchanged = stats.inserted, stats.updated, stats.unchanged

    count_merged = stats.inserted + stats.updated + stats.unchanged
    if count_merged != count_valid - run.duplicates:
        raise ReconciliationError(
            f"{contract.table}: sent {count_valid - run.duplicates} rows to MERGE, "
            f"Delta reports {count_merged} (inserted + updated + unchanged)"
        )
    return run.finish()
