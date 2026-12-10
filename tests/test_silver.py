import json

import pytest

from pitch_lakehouse.core.contracts import load_contract
from pitch_lakehouse.core.errors import QualityGateError
from pitch_lakehouse.pipeline import bronze, silver
from pitch_lakehouse.sources import statsbomb


def land(engine, lake, fixtures_dir, batch):
    matches = [
        statsbomb.flatten_match(m) for m in json.loads((fixtures_dir / "statsbomb/matches.json").read_bytes())
    ]
    shots, players = [], []
    for m in matches:
        events = json.loads((fixtures_dir / f"statsbomb/events/{m['match_id']}.json").read_bytes())
        shots += statsbomb.flatten_shots(events, m["match_id"], 43)
        lineups = json.loads((fixtures_dir / f"statsbomb/lineups/{m['match_id']}.json").read_bytes())
        players += statsbomb.flatten_lineups(lineups, m["match_date"])
    bronze.ingest(engine, lake, "bronze.statsbomb_matches", matches, "test", batch)
    bronze.ingest(engine, lake, "bronze.statsbomb_players", players, "test", batch)
    bronze.ingest(engine, lake, "bronze.statsbomb_shots", shots, "test", batch)
    return matches, shots


def promote_all(engine, lake, batch):
    return [
        silver.promote(engine, lake, load_contract(t), batch, "run-test")
        for t in ("silver.matches", "silver.players", "silver.shots")
    ]


def test_bad_rows_go_to_dead_letter_with_reason(engine, lake, fixtures_dir):
    land(engine, lake, fixtures_dir, "b1")
    _, _, shots_run = promote_all(engine, lake, "b1")

    assert (shots_run.rows_in, shots_run.rejected, shots_run.duplicates, shots_run.inserted) == (11, 1, 1, 9)
    dead = engine.to_records(engine.read(lake.deadletter_path("silver.shots")))
    assert [(d["event_id"], d["_reject_reason"]) for d in dead] == [("s-6", "xg_between_0_and_1")]


def test_rerunning_the_same_data_changes_nothing(engine, lake, fixtures_dir):
    land(engine, lake, fixtures_dir, "b1")
    promote_all(engine, lake, "b1")
    land(engine, lake, fixtures_dir, "b2")
    _, _, again = promote_all(engine, lake, "b2")

    assert (again.inserted, again.updated, again.unchanged) == (0, 0, 9)


def test_only_changed_rows_are_updated(engine, lake, fixtures_dir):
    matches, shots = land(engine, lake, fixtures_dir, "b1")
    promote_all(engine, lake, "b1")

    corrected = [{**s, "xg": 0.80} if s["event_id"] == "s-1" else s for s in shots]
    bronze.ingest(engine, lake, "bronze.statsbomb_shots", corrected, "test", "b2")
    run = silver.promote(engine, lake, load_contract("silver.shots"), "b2", "run-test")

    assert (run.inserted, run.updated) == (0, 1)
    rows = {r["event_id"]: r for r in engine.to_records(engine.read(lake.table_path("silver.shots")))}
    assert rows["s-1"]["xg"] == pytest.approx(0.80) and rows["s-1"]["_batch_id"] == "b2"
    # untouched rows keep their lineage
    # las filas sin cambios conservan su linaje
    assert rows["s-2"]["_batch_id"] == "b1"


def test_orphan_rows_block_promotion_and_nothing_is_written(engine, lake, fixtures_dir):
    _, shots = land(engine, lake, fixtures_dir, "b1")
    promote_all(engine, lake, "b1")

    orphan = [{**shots[0], "event_id": "x-1", "match_id": 9999}]
    bronze.ingest(engine, lake, "bronze.statsbomb_shots", orphan, "test", "b2")
    with pytest.raises(QualityGateError, match=r"relationship\(match_id\)"):
        silver.promote(engine, lake, load_contract("silver.shots"), "b2", "run-test")

    ids = {r["event_id"] for r in engine.to_records(engine.read(lake.table_path("silver.shots")))}
    assert "x-1" not in ids


def test_schema_drift_in_source_is_caught_by_row_checks(engine, lake, fixtures_dir):
    # xG arrives as text: the cast yields NULL and a row check sends it to dead-letter
    # el xG llega como texto: el cast da NULL y un row check lo manda a dead-letter
    _, shots = land(engine, lake, fixtures_dir, "b1")
    promote_all(engine, lake, "b1")
    drifted = [{**shots[1], "event_id": "d-1", "xg": "high"}]
    bronze.ingest(engine, lake, "bronze.statsbomb_shots", drifted, "test", "b2")
    run = silver.promote(engine, lake, load_contract("silver.shots"), "b2", "run-test")
    assert (run.rejected, run.inserted) == (1, 0)


# the same player with two spellings in one batch: the latest match wins, whatever the input order
# el mismo jugador escrito de dos formas en un lote: gana el partido más reciente, sin importar el orden
def test_dedup_keeps_the_row_from_the_latest_match(engine, lake):
    older = {
        "player_id": 4354,
        "team": "England",
        "player_name": "Philip Foden",
        "nickname": None,
        "country": "England",
        "jersey_number": 20,
        "match_date": "2022-11-21",
    }
    newer = {**older, "player_name": "Phil Foden", "match_date": "2022-12-10"}
    runs = []
    for batch, rows in (("b1", [older, newer]), ("b2", [newer, older])):
        bronze.ingest(engine, lake, "bronze.statsbomb_players", rows, "test", batch)
        runs.append(silver.promote(engine, lake, load_contract("silver.players"), batch, "run-test"))

    [row] = engine.to_records(engine.read(lake.table_path("silver.players")))
    assert row["player_name"] == "Phil Foden"
    assert (runs[1].updated, runs[1].unchanged) == (0, 1)
