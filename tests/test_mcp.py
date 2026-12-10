import pytest

from pitch_lakehouse.engines.polars_engine import PolarsEngine
from pitch_lakehouse.mcp_server import GoldCatalog, QueryError, UnsafeQueryError, validate_query
from pitch_lakehouse.pipeline.runner import RunConfig, run_pipeline


@pytest.mark.parametrize(
    "sql",
    [
        "DROP TABLE shot_map",
        "SELECT 1; DELETE FROM shot_map",
        "update shot_map set xg = 1",
        "COPY shot_map TO 'x.csv'",
        "  -- comment\n DELETE FROM x",
    ],
)
def test_write_statements_are_rejected(sql):
    with pytest.raises(UnsafeQueryError):
        validate_query(sql)


def test_assistant_can_query_gold_but_not_silver(lake, fixtures_dir):
    run_pipeline(PolarsEngine(), lake, RunConfig(statsbomb=[(43, 106)], fixtures_dir=fixtures_dir))
    catalog = GoldCatalog(lake)

    assert {t["table"] for t in catalog.list_tables()} >= {"shot_map", "player_shooting"}
    assert catalog.describe_table("shot_map")["grain"] == ["event_id"]

    top = catalog.query("SELECT player, goals FROM player_shooting ORDER BY goals DESC, xg DESC", limit=1)
    assert top["rows"] == [{"player": "Lionel Messi", "goals": 2}] and top["truncated"]

    with pytest.raises(QueryError, match="Queryable tables"):
        catalog.query("SELECT * FROM silver_shots")
