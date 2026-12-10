from __future__ import annotations

from typing import Any

import requests

# fetch_* hit the network, flatten_* are pure and tested against fixtures
# fetch_* van a la red, flatten_* son puras y se testean contra fixtures
BASE_URL = "https://raw.githubusercontent.com/statsbomb/open-data/master/data"
TIMEOUT_S = 60


def _get(path: str, session: requests.Session) -> Any:
    response = session.get(f"{BASE_URL}/{path}", timeout=TIMEOUT_S)
    response.raise_for_status()
    return response.json()


def fetch_matches(competition_id: int, season_id: int, session: requests.Session) -> list[dict]:
    return _get(f"matches/{competition_id}/{season_id}.json", session)


def fetch_events(match_id: int, session: requests.Session) -> list[dict]:
    return _get(f"events/{match_id}.json", session)


def fetch_lineups(match_id: int, session: requests.Session) -> list[dict]:
    return _get(f"lineups/{match_id}.json", session)


def _name(obj: dict | None) -> str | None:
    return obj.get("name") if obj else None


def flatten_match(raw: dict) -> dict[str, Any]:
    home, away = raw.get("home_team") or {}, raw.get("away_team") or {}
    competition, season = raw.get("competition") or {}, raw.get("season") or {}
    return {
        "match_id": raw.get("match_id"),
        "competition_id": competition.get("competition_id"),
        "season_id": season.get("season_id"),
        "competition_name": competition.get("competition_name"),
        "season_name": season.get("season_name"),
        "match_date": raw.get("match_date"),
        "stage": _name(raw.get("competition_stage")),
        "home_team": home.get("home_team_name"),
        "away_team": away.get("away_team_name"),
        "home_score": raw.get("home_score"),
        "away_score": raw.get("away_score"),
        "last_updated": raw.get("last_updated"),
    }


def flatten_shots(events: list[dict], match_id: int, competition_id: int) -> list[dict[str, Any]]:
    shots = []
    for event in events:
        if _name(event.get("type")) != "Shot":
            continue
        shot = event.get("shot") or {}
        location = event.get("location") or [None, None]
        shots.append(
            {
                "event_id": event.get("id"),
                "match_id": match_id,
                "competition_id": competition_id,
                "period": event.get("period"),
                "minute": event.get("minute"),
                "second": event.get("second"),
                "team": _name(event.get("team")),
                "player_id": (event.get("player") or {}).get("id"),
                "player": _name(event.get("player")),
                "position": _name(event.get("position")),
                "x": location[0],
                "y": location[1],
                "xg": shot.get("statsbomb_xg"),
                "outcome": _name(shot.get("outcome")),
                "body_part": _name(shot.get("body_part")),
                "technique": _name(shot.get("technique")),
                "play_pattern": _name(event.get("play_pattern")),
            }
        )
    return shots


# StatsBomb names are legal names ("Lionel Andrés Messi Cuccittini"); keep the nickname too
# StatsBomb usa nombres legales ("Lionel Andrés Messi Cuccittini"); guardamos también el apodo
def flatten_lineups(lineups: list[dict], match_date: str | None = None) -> list[dict[str, Any]]:
    return [
        {
            "player_id": player.get("player_id"),
            "player_name": player.get("player_name"),
            "nickname": player.get("player_nickname"),
            "team": team.get("team_name"),
            "country": _name(player.get("country")),
            "jersey_number": player.get("jersey_number"),
            "match_date": match_date,
        }
        for team in lineups
        for player in team.get("lineup") or []
    ]
