from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol

# each engine's native dataframe (polars.DataFrame, pyspark DataFrame, ...)
# el dataframe nativo de cada engine (polars.DataFrame, pyspark DataFrame, ...)
Frame = Any


@dataclass(frozen=True)
class MergeStats:
    inserted: int
    updated: int
    unchanged: int


# Anything expressible in shared SQL goes through sql(). Only operations whose
# syntax differs between engines (JSON, hashing, MERGE, maintenance) get a method.
# Todo lo que se puede expresar en SQL común pasa por sql(). Solo las operaciones cuya
# sintaxis cambia entre engines (JSON, hashing, MERGE, mantenimiento) tienen un método.
class Engine(Protocol):
    name: str

    def from_records(self, records: list[dict[str, Any]], columns: dict[str, str]) -> Frame: ...

    def exists(self, path: str) -> bool: ...

    def read(self, path: str) -> Frame: ...

    # creates the table if missing
    # crea la tabla si no existe
    def append(self, df: Frame, path: str, partition_by: tuple[str, ...] = ()) -> None: ...

    # one Delta commit, so readers never see a half-written table
    # un solo commit de Delta: nadie lee una tabla escrita a medias
    def overwrite(self, df: Frame, path: str, partition_by: tuple[str, ...] = ()) -> None: ...

    # updates a matched row only if _row_hash differs: re-running a batch is a no-op
    # actualiza una fila matcheada solo si cambia _row_hash: re-correr un lote no escribe nada
    def merge(
        self, df: Frame, path: str, keys: tuple[str, ...], partition_by: tuple[str, ...] = ()
    ) -> MergeStats: ...

    def sql(self, query: str, tables: dict[str, Frame]) -> Frame: ...

    # values that fail the cast become NULL; row checks catch them later
    # los valores que fallan el cast quedan en NULL; los row checks los atrapan después
    def parse_json(self, df: Frame, column: str, columns: dict[str, str], keep: tuple[str, ...]) -> Frame: ...

    # must match core.hashing.reference_row_hash byte for byte
    # tiene que coincidir byte a byte con core.hashing.reference_row_hash
    def with_row_hash(self, df: Frame, columns: dict[str, str]) -> Frame: ...

    # keeps the row with the greatest order_by per key
    # se queda con la fila de mayor order_by por clave
    def deduplicate(self, df: Frame, keys: tuple[str, ...], order_by: str) -> Frame: ...

    def count(self, df: Frame) -> int: ...

    def column_names(self, df: Frame) -> list[str]: ...

    def to_records(self, df: Frame, limit: int | None = None) -> list[dict[str, Any]]: ...

    def optimize(self, path: str, zorder_by: tuple[str, ...] = ()) -> None: ...

    def vacuum(self, path: str, retention_hours: int) -> None: ...
