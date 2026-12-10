from __future__ import annotations

import hashlib
from typing import Any

import polars as pl
from deltalake import DeltaTable, write_deltalake

from pitch_lakehouse.core.hashing import FLOAT_SCALE, HASH_COLUMN, NULL_TOKEN, SEPARATOR
from pitch_lakehouse.engines.base import MergeStats

POLARS_TYPES: dict[str, pl.DataType] = {
    "string": pl.Utf8(),
    "int64": pl.Int64(),
    "float64": pl.Float64(),
    "bool": pl.Boolean(),
    "timestamp": pl.Datetime("us"),
    "date": pl.Date(),
}


def _sha256(series: pl.Series) -> pl.Series:
    return pl.Series([hashlib.sha256(v.encode("utf-8")).hexdigest() for v in series], dtype=pl.Utf8)


def _canonical(column: str, logical_type: str) -> pl.Expr:
    expr = pl.col(column)
    if logical_type == "float64":
        expr = (expr * FLOAT_SCALE).round(0).cast(pl.Int64)
    elif logical_type == "timestamp":
        expr = expr.dt.epoch("us")
    return expr.cast(pl.Utf8).fill_null(NULL_TOKEN)


def _from_text(expr: pl.Expr, logical_type: str) -> pl.Expr:
    if logical_type == "bool":
        return pl.when(expr == "true").then(True).when(expr == "false").then(False)
    if logical_type == "timestamp":
        return expr.str.replace(r"Z$", "").str.to_datetime(strict=False, time_unit="us")
    if logical_type == "date":
        return expr.str.slice(0, 10).str.to_date(strict=False)
    if logical_type == "int64":
        # JSON may carry 3 or 3.0 for the same integer
        # el JSON puede traer 3 o 3.0 para el mismo entero
        return expr.cast(pl.Float64, strict=False).cast(pl.Int64, strict=False)
    return expr.cast(POLARS_TYPES[logical_type], strict=False)


class PolarsEngine:
    name = "polars"

    def from_records(self, records: list[dict[str, Any]], columns: dict[str, str]) -> pl.DataFrame:
        schema = {c: POLARS_TYPES[t] for c, t in columns.items()}
        return pl.DataFrame(records, schema=schema, strict=False)

    def exists(self, path: str) -> bool:
        return DeltaTable.is_deltatable(path)

    def read(self, path: str) -> pl.DataFrame:
        return pl.read_delta(path)

    def append(self, df: pl.DataFrame, path: str, partition_by: tuple[str, ...] = ()) -> None:
        write_deltalake(
            path,
            df.to_arrow(),
            mode="append",
            partition_by=list(partition_by) or None,
            schema_mode="merge",
        )

    def overwrite(self, df: pl.DataFrame, path: str, partition_by: tuple[str, ...] = ()) -> None:
        write_deltalake(
            path,
            df.to_arrow(),
            mode="overwrite",
            partition_by=list(partition_by) or None,
            schema_mode="overwrite",
        )

    def merge(
        self, df: pl.DataFrame, path: str, keys: tuple[str, ...], partition_by: tuple[str, ...] = ()
    ) -> MergeStats:
        if not self.exists(path):
            self.overwrite(df, path, partition_by)
            return MergeStats(inserted=df.height, updated=0, unchanged=0)
        predicate = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        metrics = (
            DeltaTable(path)
            .merge(source=df.to_arrow(), predicate=predicate, source_alias="s", target_alias="t")
            .when_matched_update_all(predicate=f"t.{HASH_COLUMN} <> s.{HASH_COLUMN}")
            .when_not_matched_insert_all()
            .execute()
        )
        inserted = int(metrics.get("num_target_rows_inserted", 0))
        updated = int(metrics.get("num_target_rows_updated", 0))
        return MergeStats(inserted, updated, df.height - inserted - updated)

    def sql(self, query: str, tables: dict[str, pl.DataFrame]) -> pl.DataFrame:
        return pl.SQLContext(frames=tables).execute(query, eager=True)

    def parse_json(
        self, df: pl.DataFrame, column: str, columns: dict[str, str], keep: tuple[str, ...]
    ) -> pl.DataFrame:
        extracted = [
            _from_text(pl.col(column).str.json_path_match(f"$.{name}"), t).alias(name)
            for name, t in columns.items()
        ]
        return df.select(*extracted, *keep)

    def with_row_hash(self, df: pl.DataFrame, columns: dict[str, str]) -> pl.DataFrame:
        payload = pl.concat_str([_canonical(c, t) for c, t in columns.items()], separator=SEPARATOR)
        return df.with_columns(payload.map_batches(_sha256, return_dtype=pl.Utf8).alias(HASH_COLUMN))

    def deduplicate(self, df: pl.DataFrame, keys: tuple[str, ...], order_by: str) -> pl.DataFrame:
        return df.sort(order_by, descending=True, nulls_last=True).unique(
            subset=list(keys), keep="first", maintain_order=True
        )

    def count(self, df: pl.DataFrame) -> int:
        return df.height

    def column_names(self, df: pl.DataFrame) -> list[str]:
        return df.columns

    def to_records(self, df: pl.DataFrame, limit: int | None = None) -> list[dict[str, Any]]:
        return (df.head(limit) if limit else df).to_dicts()

    def optimize(self, path: str, zorder_by: tuple[str, ...] = ()) -> None:
        table = DeltaTable(path)
        if zorder_by:
            table.optimize.z_order(list(zorder_by))
        else:
            table.optimize.compact()

    def vacuum(self, path: str, retention_hours: int) -> None:
        DeltaTable(path).vacuum(
            retention_hours=retention_hours, enforce_retention_duration=False, dry_run=False
        )
