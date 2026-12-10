from __future__ import annotations

import json
import logging
import uuid
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path

import requests

from pitch_lakehouse.core.contracts import load_layer
from pitch_lakehouse.core.errors import PitchLakehouseError
from pitch_lakehouse.core.lake import Lake
from pitch_lakehouse.core.observability import TableRun, write_run_log
from pitch_lakehouse.engines.base import Engine
from pitch_lakehouse.pipeline import bronze, gold, silver
from pitch_lakehouse.sources import football_data, statsbomb

log = logging.getLogger(__name__)


def new_id(prefix: str) -> str:
    return f"{prefix}-{datetime.now(UTC):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"


@dataclass
class RunConfig:
    # (competition_id, season_id)
    statsbomb: list[tuple[int, int]] = field(default_factory=list)
    max_matches: int | None = None
    # competition codes
    # códigos de competencia
    football_data: list[str] = field(default_factory=list)
    football_data_token: str | None = None
    # offline: read the same JSON from disk
    # offline: lee el mismo JSON desde disco
    fixtures_dir: Path | None = None


def land_statsbomb(engine: Engine, lake: Lake, config: RunConfig, batch_id: str) -> None:
    session = requests.Session()
    for competition_id, season_id in config.statsbomb:
        if config.fixtures_dir:
            raw_matches = json.loads((config.fixtures_dir / "statsbomb" / "matches.json").read_bytes())
        else:
            raw_matches = statsbomb.fetch_matches(competition_id, season_id, session)
        raw_matches = raw_matches[: config.max_matches] if config.max_matches else raw_matches

        matches = [statsbomb.flatten_match(m) for m in raw_matches]
        log.info(f"statsbomb {competition_id}:{season_id}: {len(matches)} matches")
        bronze.ingest(engine, lake, "bronze.statsbomb_matches", matches, "statsbomb", batch_id)

        shots: list[dict] = []
        players: list[dict] = []
        for match in matches:
            match_id = match["match_id"]
            if config.fixtures_dir:
                folder = config.fixtures_dir / "statsbomb"
                events = json.loads((folder / "events" / f"{match_id}.json").read_bytes())
                lineups = json.loads((folder / "lineups" / f"{match_id}.json").read_bytes())
            else:
                events = statsbomb.fetch_events(match_id, session)
                lineups = statsbomb.fetch_lineups(match_id, session)
            log.debug(f"statsbomb match {match_id}: {len(events)} events")
            shots += statsbomb.flatten_shots(events, match_id, competition_id)
            players += statsbomb.flatten_lineups(lineups, match["match_date"])
        bronze.ingest(engine, lake, "bronze.statsbomb_players", players, "statsbomb", batch_id)
        bronze.ingest(engine, lake, "bronze.statsbomb_shots", shots, "statsbomb", batch_id)
        log.info(
            f"statsbomb {competition_id}:{season_id}: landed {len(shots)} shots, {len(players)} lineup rows"
        )


def land_football_data(engine: Engine, lake: Lake, config: RunConfig, batch_id: str) -> dict[str, str]:
    session = requests.Session()
    today = datetime.now(UTC).date()
    watermarks = {}
    for competition in config.football_data:
        key = f"football_data.{competition}"
        if config.fixtures_dir:
            raw = json.loads((config.fixtures_dir / "football_data" / f"{competition}.json").read_bytes())
            raw = raw.get("matches", raw)
        else:
            if not config.football_data_token:
                raise PitchLakehouseError("FOOTBALL_DATA_TOKEN is required for football-data.org")
            start, end = football_data.incremental_window(lake.get_watermark(key), today)
            log.info(f"football-data {competition}: fetching {start} to {end}")
            raw = football_data.fetch_matches(competition, start, end, config.football_data_token, session)
        records = [football_data.flatten_match(m, competition) for m in raw]
        bronze.ingest(engine, lake, "bronze.fd_matches", records, "football-data.org", batch_id)
        log.info(f"football-data {competition}: landed {len(records)} matches")
        if not config.fixtures_dir:
            watermarks[key] = date.isoformat(today)
    return watermarks


# one table failing doesn't stop the others; the CLI exits 1 if any failed
# que falle una tabla no frena a las demás; el CLI sale con 1 si alguna falló
def _guarded(run: TableRun, step) -> TableRun:
    try:
        run = step()
    except PitchLakehouseError as error:
        run.status, run.message = "failed", str(error)
        run.finish()
    if run.status == "failed":
        log.error(f"FAIL {run.table_name}: {run.message}")
    elif run.status == "skipped":
        log.warning(f"SKIP {run.table_name}: {run.message}")
    elif run.layer == "gold":
        log.info(f"{run.table_name}: {run.rows_in} rows")
    else:
        log.info(
            f"{run.table_name}: {run.rows_in} in, {run.inserted} inserted, {run.updated} updated, "
            f"{run.unchanged} unchanged, {run.rejected} rejected, {run.duplicates} dupes"
        )
    return run


def promote_silver(engine: Engine, lake: Lake, batch_id: str, run_id: str) -> list[TableRun]:
    runs = []
    for contract in load_layer("silver"):
        placeholder = TableRun(run_id, contract.table, "silver", engine.name)
        runs.append(
            _guarded(placeholder, lambda c=contract: silver.promote(engine, lake, c, batch_id, run_id))
        )
    return runs


def build_gold(engine: Engine, lake: Lake, run_id: str) -> list[TableRun]:
    runs = []
    for model in gold.load_models():
        placeholder = TableRun(run_id, model.table, "gold", engine.name)
        runs.append(_guarded(placeholder, lambda m=model: gold.build(engine, lake, m, run_id)))
    return runs


def run_pipeline(engine: Engine, lake: Lake, config: RunConfig) -> list[TableRun]:
    run_id, batch_id = new_id("run"), new_id("batch")
    if config.statsbomb:
        land_statsbomb(engine, lake, config, batch_id)
    watermarks = land_football_data(engine, lake, config, batch_id) if config.football_data else {}
    runs = promote_silver(engine, lake, batch_id, run_id)
    # silver reads only this batch: if it fails, the next run has to fetch the same window again
    # silver lee solo este lote: si falla, la próxima corrida tiene que volver a pedir la misma ventana
    if any(r.table_name == "silver.fd_matches" and r.status == "failed" for r in runs):
        log.warning(f"SKIP watermark update for {sorted(watermarks)}: silver.fd_matches failed")
    else:
        for key, value in watermarks.items():
            lake.set_watermark(key, value)
    runs += build_gold(engine, lake, run_id)
    write_run_log(engine, lake, runs)
    return runs


def maintain(engine: Engine, lake: Lake, retention_hours: int) -> list[str]:
    done = []
    for contract in load_layer("silver") + load_layer("gold"):
        path = lake.table_path(contract.table)
        if engine.exists(path):
            engine.optimize(path, contract.zorder_by)
            engine.vacuum(path, retention_hours)
            done.append(contract.table)
    return done
