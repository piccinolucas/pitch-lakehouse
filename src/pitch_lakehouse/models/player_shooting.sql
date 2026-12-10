-- depends_on: silver.shots, silver.players
-- Names are attributes, never keys: events spell the same player_id two ways
-- ("Phil Foden" / "Philip Foden").
-- Los nombres son atributos, nunca claves: los eventos escriben el mismo player_id de dos
-- formas ("Phil Foden" / "Philip Foden").
WITH shooting AS (
    SELECT
        player_id,
        team,
        MAX(player) AS event_name,
        COUNT(DISTINCT match_id) AS matches,
        COUNT(*) AS shots,
        SUM(CASE WHEN outcome = 'Goal' THEN 1 ELSE 0 END) AS goals,
        SUM(xg) AS xg
    FROM silver_shots
    WHERE period < 5 AND player_id IS NOT NULL
    GROUP BY player_id, team
)
SELECT
    s.player_id,
    COALESCE(p.nickname, p.player_name, s.event_name) AS player,
    s.team,
    s.matches,
    s.shots,
    s.goals,
    ROUND(s.xg, 3) AS xg,
    ROUND(s.xg / s.shots, 3) AS xg_per_shot,
    ROUND(s.goals - s.xg, 3) AS goals_minus_xg
FROM shooting s
LEFT JOIN silver_players p ON s.player_id = p.player_id AND s.team = p.team
