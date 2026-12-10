from __future__ import annotations

import os
from pathlib import Path

import pytest

from pitch_lakehouse.core.lake import Lake

FIXTURES = Path(__file__).parent / "fixtures"
# tests that take `engine` run once per engine; Spark only with PITCH_TEST_SPARK=1 (CI)
# los tests que reciben `engine` corren una vez por engine; Spark solo con PITCH_TEST_SPARK=1 (CI)
ENGINES = ["polars"] + (["spark"] if os.environ.get("PITCH_TEST_SPARK") == "1" else [])


@pytest.fixture(scope="session")
def _spark_engine():
    if "spark" not in ENGINES:
        yield None
        return
    from pitch_lakehouse.engines.spark_engine import SparkEngine

    engine = SparkEngine()
    yield engine
    engine.spark.stop()


@pytest.fixture(params=ENGINES)
def engine(request, _spark_engine):
    if request.param == "spark":
        return _spark_engine
    from pitch_lakehouse.engines.polars_engine import PolarsEngine

    return PolarsEngine()


@pytest.fixture
def lake(tmp_path) -> Lake:
    return Lake(str(tmp_path / "lake"))


@pytest.fixture
def fixtures_dir() -> Path:
    return FIXTURES
