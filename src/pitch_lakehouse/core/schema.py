from __future__ import annotations

from pitch_lakehouse.core.contracts import Contract
from pitch_lakehouse.core.errors import SchemaContractError
from pitch_lakehouse.engines.base import Engine, Frame

SQL_TYPES = {
    "string": "STRING",
    "int64": "BIGINT",
    "float64": "DOUBLE",
    "bool": "BOOLEAN",
    "timestamp": "TIMESTAMP",
    "date": "DATE",
}


def conform(engine: Engine, df: Frame, contract: Contract, extra: tuple[str, ...] = ()) -> Frame:
    # a missing column fails hard: a source or model that drops one must not reach consumers
    # una columna faltante falla en seco: una fuente o modelo que la pierde no llega a los consumidores
    present = set(engine.column_names(df))
    missing = [c for c in contract.columns if c not in present]
    if missing:
        raise SchemaContractError(f"{contract.table} is missing columns: {', '.join(missing)}")
    cols = [f"CAST({c} AS {SQL_TYPES[t]}) AS {c}" for c, t in contract.columns.items()]
    cols += [c for c in extra if c in present]
    return engine.sql(f"SELECT {', '.join(cols)} FROM src", {"src": df})
