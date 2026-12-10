import json
from datetime import UTC, datetime

from pitch_lakehouse.cli import main
from pitch_lakehouse.core.errors import ReconciliationError
from pitch_lakehouse.engines.polars_engine import PolarsEngine
from pitch_lakehouse.pipeline import silver
from pitch_lakehouse.pipeline.runner import RunConfig, maintain, run_pipeline
from pitch_lakehouse.sources import football_data

TODAY = datetime.now(UTC).date().isoformat()


def online_fd_config(monkeypatch, fixtures_dir):
    raw = json.loads((fixtures_dir / "football_data/PD.json").read_bytes())["matches"]
    monkeypatch.setattr(football_data, "fetch_matches", lambda *args: raw)
    return RunConfig(football_data=["PD"], football_data_token="t")


def block_fd_matches(monkeypatch):
    promote = silver.promote

    def promote_or_fail(engine, lake, contract, batch_id, run_id):
        if contract.table == "silver.fd_matches":
            raise ReconciliationError("blocked by the test")
        return promote(engine, lake, contract, batch_id, run_id)

    monkeypatch.setattr(silver, "promote", promote_or_fail)


def test_watermark_moves_once_silver_has_the_batch(monkeypatch, lake, fixtures_dir):
    run_pipeline(PolarsEngine(), lake, online_fd_config(monkeypatch, fixtures_dir))
    assert lake.get_watermark("football_data.PD") == TODAY


def test_watermark_stays_when_silver_fails(monkeypatch, lake, fixtures_dir):
    config = online_fd_config(monkeypatch, fixtures_dir)
    block_fd_matches(monkeypatch)
    runs = run_pipeline(PolarsEngine(), lake, config)
    assert any(r.table_name == "silver.fd_matches" and r.status == "failed" for r in runs)
    assert lake.get_watermark("football_data.PD") is None


def test_maintain_keeps_every_row(engine, lake, fixtures_dir):
    run_pipeline(engine, lake, RunConfig(statsbomb=[(43, 106)], fixtures_dir=fixtures_dir))
    tables = ["silver.matches", "silver.players", "silver.shots", "gold.shot_map"]
    before = {t: engine.count(engine.read(lake.table_path(t))) for t in tables}

    done = maintain(engine, lake, retention_hours=168)

    assert set(tables) <= set(done) and "silver.fd_matches" not in done
    assert {t: engine.count(engine.read(lake.table_path(t))) for t in tables} == before


def test_cli_prints_the_report_and_writes_the_summary(tmp_path, fixtures_dir, capsys):
    summary = tmp_path / "summary.md"
    argv = ["--lake", str(tmp_path / "lake"), "run", "--statsbomb", "43:106"]
    exit_code = main([*argv, "--fixtures", str(fixtures_dir), "--summary", str(summary)])

    assert exit_code == 0
    assert "| success | `silver.shots` |" in capsys.readouterr().out
    assert summary.read_text(encoding="utf-8").startswith("## Lakehouse refresh (polars)")


def test_cli_exits_1_when_a_table_fails(monkeypatch, tmp_path, fixtures_dir):
    block_fd_matches(monkeypatch)
    argv = ["--lake", str(tmp_path / "lake"), "run", "--football-data", "PD", "--fixtures", str(fixtures_dir)]
    assert main(argv) == 1
