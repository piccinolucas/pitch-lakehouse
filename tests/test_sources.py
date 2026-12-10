import json
import logging
from datetime import date

import pytest

from pitch_lakehouse.sources import football_data, statsbomb


def test_flatten_shots_keeps_only_shots(fixtures_dir):
    events = json.loads((fixtures_dir / "statsbomb/events/1001.json").read_bytes())
    shots = statsbomb.flatten_shots(events, 1001, 43)
    # 9 events, 1 pass
    # 9 eventos, 1 pase
    assert len(shots) == 8
    first = shots[0]
    assert (
        first["player"] == "Lionel Andrés Messi Cuccittini" and first["xg"] == 0.7835 and first["x"] == 108.0
    )


def test_flatten_fd_match_reads_score_and_season(fixtures_dir):
    raw = json.loads((fixtures_dir / "football_data/PD.json").read_bytes())["matches"][0]
    row = football_data.flatten_match(raw, "PD")
    assert (row["home_goals"], row["away_goals"], row["season_start"]) == (2, 1, 2026)


def test_incremental_window_uses_watermark_with_lookback():
    start, end = football_data.incremental_window("2026-12-01", date(2026, 12, 10))
    assert (start, end) == (date(2026, 11, 28), date(2026, 12, 10))


def test_first_run_backfills():
    start, _ = football_data.incremental_window(None, date(2026, 12, 10), initial_days=30)
    assert start == date(2026, 11, 10)


def test_flatten_lineups_keeps_nickname(fixtures_dir):
    lineups = json.loads((fixtures_dir / "statsbomb/lineups/1001.json").read_bytes())
    messi = next(p for p in statsbomb.flatten_lineups(lineups) if p["player_id"] == 5503)
    assert (messi["nickname"], messi["team"]) == ("Lionel Messi", "Argentina")


class FakeResponse:
    def __init__(self, status_code, body=None):
        self.status_code, self.headers, self._body = status_code, {"Retry-After": "1"}, body

    def raise_for_status(self):
        pass

    def json(self):
        return self._body


class FakeSession:
    def __init__(self, responses):
        self.responses = responses

    def get(self, *args, **kwargs):
        return self.responses.pop(0)


def test_rate_limit_is_retried_and_logged(monkeypatch, caplog):
    monkeypatch.setattr(football_data.time, "sleep", lambda s: None)
    session = FakeSession([FakeResponse(429), FakeResponse(200, {"matches": [{"id": 1}]})])
    with caplog.at_level(logging.WARNING):
        matches = football_data.fetch_matches("PD", date(2026, 12, 1), date(2026, 12, 10), "t", session)
    assert matches == [{"id": 1}]
    assert "rate limited, retrying in 1s" in caplog.text


def test_rate_limit_gives_up_after_max_retries(monkeypatch):
    monkeypatch.setattr(football_data.time, "sleep", lambda s: None)
    session = FakeSession([FakeResponse(429) for _ in range(football_data.MAX_RETRIES)])
    with pytest.raises(RuntimeError, match="kept rate-limiting"):
        football_data.fetch_matches("PD", date(2026, 12, 1), date(2026, 12, 10), "t", session)
