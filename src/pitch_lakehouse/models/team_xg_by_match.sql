-- depends_on: silver.shots, silver.matches
-- Built from matches, not from shots: a team that never shot (Costa Rica vs Spain,
-- 2022) must appear with zeros, not disappear.
-- Se arma desde los partidos, no desde los tiros: un equipo que no pateó nunca (Costa Rica
-- vs España, 2022) tiene que aparecer con ceros, no desaparecer.
WITH teams AS (
    SELECT match_id, match_date, competition_name, stage, home_team AS team, away_team AS opponent
    FROM silver_matches
    UNION ALL
    SELECT match_id, match_date, competition_name, stage, away_team AS team, home_team AS opponent
    FROM silver_matches
),
shots AS (
    SELECT
        match_id, team,
        COUNT(*) AS shots,
        SUM(CASE WHEN outcome = 'Goal' THEN 1 ELSE 0 END) AS goals,
        SUM(xg) AS xg
    FROM silver_shots
    WHERE period < 5
    GROUP BY match_id, team
)
SELECT
    t.match_id, t.match_date, t.competition_name, t.stage, t.team, t.opponent,
    COALESCE(s.shots, 0) AS shots,
    COALESCE(s.goals, 0) AS goals,
    ROUND(COALESCE(s.xg, 0), 3) AS xg,
    CASE WHEN COALESCE(s.shots, 0) = 0 THEN 0 ELSE ROUND(s.xg / s.shots, 3) END AS xg_per_shot
FROM teams t
LEFT JOIN shots s ON t.match_id = s.match_id AND t.team = s.team
