from __future__ import annotations

from pitch_lakehouse.engines.base import Engine, MergeStats

AVAILABLE_ENGINES = ("polars", "spark")


# lazy imports: the default install has no pyspark and no JVM
# imports diferidos: la instalación por defecto no trae pyspark ni JVM
def get_engine(name: str) -> Engine:
    if name == "polars":
        from pitch_lakehouse.engines.polars_engine import PolarsEngine

        return PolarsEngine()
    if name == "spark":
        from pitch_lakehouse.engines.spark_engine import SparkEngine

        return SparkEngine()
    raise ValueError(f"Unknown engine {name!r}; choose one of {AVAILABLE_ENGINES}")


__all__ = ["AVAILABLE_ENGINES", "Engine", "MergeStats", "get_engine"]
