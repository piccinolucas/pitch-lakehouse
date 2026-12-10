from __future__ import annotations

import logging
import time
from datetime import date, timedelta
from typing import Any

import requests

BASE_URL = "https://api.football-data.org/v4"
# Re-read a few days before the watermark: scores and dates get corrected after the
# fact, and the row-hash MERGE makes the overlap cheap.
# Se releen unos días antes del watermark: resultados y fechas se corrigen después,
# y el MERGE por row hash hace que el solapamiento salga barato.
LOOKBACK_DAYS = 3
MAX_RETRIES = 4

log = logging.getLogger(__name__)


def fetch_matches(
    competition: str, date_from: date, date_to: date, token: str, session: requests.Session
) -> list[dict]:
    url = f"{BASE_URL}/competitions/{competition}/matches"
    params = {"dateFrom": date_from.isoformat(), "dateTo": date_to.isoformat()}
    for attempt in range(MAX_RETRIES):
        response = session.get(url, params=params, headers={"X-Auth-Token": token}, timeout=60)
        # free tier: 10 requests/minute
        # plan gratuito: 10 requests por minuto
        if response.status_code == 429:
            wait_s = int(response.headers.get("Retry-After", 2 ** (attempt + 3)))
            log.warning(f"football-data {competition}: rate limited, retrying in {wait_s}s")
            time.sleep(wait_s)
            continue
        response.raise_for_status()
        return response.json().get("matches", [])
    raise RuntimeError(f"football-data.org kept rate-limiting {competition} after {MAX_RETRIES} tries")


def incremental_window(watermark: str | None, today: date, initial_days: int = 120) -> tuple[date, date]:
    start = (
        date.fromisoformat(watermark) - timedelta(days=LOOKBACK_DAYS)
        if watermark
        else today - timedelta(days=initial_days)
    )
    return start, today


def flatten_match(raw: dict, competition: str) -> dict[str, Any]:
    full_time = (raw.get("score") or {}).get("fullTime") or {}
    season = raw.get("season") or {}
    return {
        "match_id": raw.get("id"),
        "competition": competition,
        "season_start": int(season["startDate"][:4]) if season.get("startDate") else None,
        "utc_date": raw.get("utcDate"),
        "status": raw.get("status"),
        "matchday": raw.get("matchday"),
        "home_team": (raw.get("homeTeam") or {}).get("name"),
        "away_team": (raw.get("awayTeam") or {}).get("name"),
        "home_goals": full_time.get("home"),
        "away_goals": full_time.get("away"),
        "last_updated": raw.get("lastUpdated"),
    }
