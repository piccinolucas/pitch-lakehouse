from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from pitch_lakehouse.core.hashing import FLOAT_SCALE, HASH_COLUMN, NULL_TOKEN, SEPARATOR
from pitch_lakehouse.engines.base import MergeStats

try:
    from delta import configure_spark_with_delta_pip
    from delta.tables import DeltaTable
    from pyspark.sql import DataFrame, SparkSession, Window
    from pyspark.sql import functions as F
    from pyspark.sql import types as T
except ImportError as exc:
    raise ImportError("Install the Spark extra: pip install 'pitch-lakehouse[spark]'") from exc

SPARK_TYPES = {
    "string": T.StringType(),
    "int64": T.LongType(),
    "float64": T.DoubleType(),
    "bool": T.BooleanType(),
    "timestamp": T.TimestampType(),
    "date": T.DateType(),
}


# local session for dev and CI; on Fabric or Databricks pass the platform's session instead
# sesión local para dev y CI; en Fabric o Databricks se pasa la sesión de la plataforma
def build_session(app_name: str = "pitch-lakehouse") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .config("spark.ui.enabled", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def _canonical(column: str, logical_type: str):
    col = F.col(column)
    if logical_type == "float64":
        col = F.round(col * FLOAT_SCALE, 0).cast("bigint")
    elif logical_type == "timestamp":
        col = F.unix_micros(col)
    elif logical_type == "bool":
        col = F.when(col, F.lit("true")).when(~col, F.lit("false"))
    return F.coalesce(col.cast("string"), F.lit(NULL_TOKEN))


def _from_text(text, logical_type: str):
    if logical_type == "bool":
        return F.when(text == "true", True).when(text == "false", False)
    if logical_type == "timestamp":
        return F.to_timestamp(F.regexp_replace(text, "Z$", ""))
    if logical_type == "date":
        return F.to_date(F.substring(text, 1, 10))
    if logical_type == "int64":
        return text.cast("double").cast("bigint")
    return text.cast(SPARK_TYPES[logical_type])


class SparkEngine:
    name = "spark"

    def __init__(self, spark: SparkSession | None = None):
        self.spark = spark or build_session()

    def from_records(self, records: list[dict[str, Any]], columns: dict[str, str]) -> DataFrame:
        schema = T.StructType([T.StructField(c, SPARK_TYPES[t], True) for c, t in columns.items()])

        def value(record, column, logical_type):
            v = record.get(column)
            # PySpark reads naive datetimes in the machine's local zone; the lake is UTC
            # PySpark lee los datetimes sin zona en la zona local de la máquina; el lake es UTC
            if logical_type == "timestamp" and isinstance(v, datetime) and v.tzinfo is None:
                return v.replace(tzinfo=UTC)
            return v

        rows = [tuple(value(r, c, t) for c, t in columns.items()) for r in records]
        return self.spark.createDataFrame(rows, schema)

    def exists(self, path: str) -> bool:
        return DeltaTable.isDeltaTable(self.spark, path)

    def read(self, path: str) -> DataFrame:
        return self.spark.read.format("delta").load(path)

    def _writer(self, df: DataFrame, mode: str, partition_by: tuple[str, ...]):
        writer = df.write.format("delta").mode(mode)
        if mode == "append":
            writer = writer.option("mergeSchema", "true")
        else:
            writer = writer.option("overwriteSchema", "true")
        return writer.partitionBy(*partition_by) if partition_by else writer

    def append(self, df: DataFrame, path: str, partition_by: tuple[str, ...] = ()) -> None:
        self._writer(df, "append", partition_by).save(path)

    def overwrite(self, df: DataFrame, path: str, partition_by: tuple[str, ...] = ()) -> None:
        self._writer(df, "overwrite", partition_by).save(path)

    def merge(
        self, df: DataFrame, path: str, keys: tuple[str, ...], partition_by: tuple[str, ...] = ()
    ) -> MergeStats:
        count_rows = df.count()
        if not self.exists(path):
            self.overwrite(df, path, partition_by)
            return MergeStats(inserted=count_rows, updated=0, unchanged=0)
        tgt = DeltaTable.forPath(self.spark, path)
        (
            tgt.alias("t")
            .merge(df.alias("s"), " AND ".join(f"t.{k} = s.{k}" for k in keys))
            .whenMatchedUpdateAll(condition=f"t.{HASH_COLUMN} <> s.{HASH_COLUMN}")
            .whenNotMatchedInsertAll()
            .execute()
        )
        metrics = tgt.history(1).select("operationMetrics").first()[0]
        inserted = int(metrics.get("numTargetRowsInserted", 0))
        updated = int(metrics.get("numTargetRowsUpdated", 0))
        return MergeStats(inserted, updated, count_rows - inserted - updated)

    def sql(self, query: str, tables: dict[str, DataFrame]) -> DataFrame:
        for name, df in tables.items():
            df.createOrReplaceTempView(name)
        return self.spark.sql(query)

    def parse_json(
        self, df: DataFrame, column: str, columns: dict[str, str], keep: tuple[str, ...]
    ) -> DataFrame:
        extracted = [
            _from_text(F.get_json_object(F.col(column), f"$.{name}"), t).alias(name)
            for name, t in columns.items()
        ]
        return df.select(*extracted, *keep)

    def with_row_hash(self, df: DataFrame, columns: dict[str, str]) -> DataFrame:
        payload = F.concat_ws(SEPARATOR, *[_canonical(c, t) for c, t in columns.items()])
        return df.withColumn(HASH_COLUMN, F.sha2(payload, 256))

    def deduplicate(self, df: DataFrame, keys: tuple[str, ...], order_by: str) -> DataFrame:
        window = Window.partitionBy(*keys).orderBy(F.col(order_by).desc_nulls_last())
        return df.withColumn("_rn", F.row_number().over(window)).where("_rn = 1").drop("_rn")

    def count(self, df: DataFrame) -> int:
        return df.count()

    def column_names(self, df: DataFrame) -> list[str]:
        return df.columns

    def to_records(self, df: DataFrame, limit: int | None = None) -> list[dict[str, Any]]:
        rows = df.limit(limit).collect() if limit else df.collect()
        return [r.asDict() for r in rows]

    def optimize(self, path: str, zorder_by: tuple[str, ...] = ()) -> None:
        builder = DeltaTable.forPath(self.spark, path).optimize()
        builder.executeZOrderBy(*zorder_by) if zorder_by else builder.executeCompaction()

    def vacuum(self, path: str, retention_hours: int) -> None:
        DeltaTable.forPath(self.spark, path).vacuum(retention_hours)
