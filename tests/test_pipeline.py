import json

import pytest

from pitch_lakehouse.core.contracts import load_contract
from pitch_lakehouse.core.lake import Lake
from pitch_lakehouse.pipeline import bronze, silver
from pitch_lakehouse.pipeline.runner import RunConfig, build_gold, run_pipeline
from pitch_lakehouse.sources import statsbomb


@pytest.fixture
def built_lake(engine, lake, fixtures_dir) -> Lake:
    config = RunConfig(statsbomb=[(43, 106)], football_data=["PD"], fixtures_dir=fixtures_dir)
    runs = run_pipeline(engine, lake, config)
    assert all(r.status == "success" for r in runs), [(r.table_name, r.message) for r in runs]
    return lake


def gold(engine, lake, table):
    return engine.to_records(engine.read(lake.table_path(f"gold.{table}")))


def test_team_xg_excludes_shootout_and_quarantined_rows(engine, built_lake):
    rows = {(r["match_id"], r["team"]): r for r in gold(engine, built_lake, "team_xg_by_match")}
    argentina = rows[(1001, "Argentina")]
    assert (argentina["shots"], argentina["goals"], argentina["opponent"]) == (3, 3, "France")
    assert argentina["xg"] == pytest.approx(1.549)
    assert rows[(1001, "France")]["xg"] == pytest.approx(0.905)


def test_player_shooting_goals_minus_xg(engine, built_lake):
    messi = next(r for r in gold(engine, built_lake, "player_shooting") if r["player"] == "Lionel Messi")
    assert (messi["shots"], messi["goals"]) == (2, 2)
    assert messi["goals_minus_xg"] == pytest.approx(2 - 0.7835 - 0.3555, abs=1e-3)


def test_league_table_ranks_by_points_then_goal_difference(engine, built_lake):
    table = sorted(gold(engine, built_lake, "league_table"), key=lambda r: r["position"])
    assert [(r["team"], r["points"]) for r in table] == [
        ("Real Madrid CF", 6),
        ("FC Barcelona", 1),
        ("Atlético de Madrid", 1),
    ]


def test_run_log_records_every_table(engine, built_lake):
    log = engine.to_records(engine.read(built_lake.run_log_path))
    assert {r["table_name"] for r in log} >= {"silver.shots", "gold.league_table"}


def test_gold_waits_for_missing_inputs(engine, lake, fixtures_dir):
    runs = run_pipeline(engine, lake, RunConfig(statsbomb=[(43, 106)], fixtures_dir=fixtures_dir))
    league = next(r for r in runs if r.table_name == "gold.league_table")
    assert league.status == "skipped" and "silver.fd_matches" in league.message


def test_every_team_of_every_match_appears_even_without_shots(engine, built_lake):
    rows = gold(engine, built_lake, "team_xg_by_match")
    # 2 matches x 2 teams
    # 2 partidos x 2 equipos
    assert len(rows) == 2 * 2


def test_player_name_variants_do_not_duplicate_players(engine, lake, fixtures_dir):
    run_pipeline(engine, lake, RunConfig(statsbomb=[(43, 106)], fixtures_dir=fixtures_dir))
    events = json.loads((fixtures_dir / "statsbomb/events/1002.json").read_bytes())
    shot = {**statsbomb.flatten_shots(events, 1002, 43)[0], "event_id": "v-1", "player": "Y. En-Nesyri"}
    bronze.ingest(engine, lake, "bronze.statsbomb_shots", [shot], "test", "b-variant")
    silver.promote(engine, lake, load_contract("silver.shots"), "b-variant", "run-x")
    runs = build_gold(engine, lake, "run-x")
    assert all(r.status == "success" for r in runs if r.table_name == "gold.player_shooting")
    rows = [r for r in gold(engine, lake, "player_shooting") if r["player_id"] == 77]
    assert len(rows) == 1 and rows[0]["shots"] == 2
