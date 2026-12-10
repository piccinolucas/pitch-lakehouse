-- depends_on: silver.fd_matches
WITH results AS (
    SELECT competition, season_start, home_team AS team, home_goals AS gf, away_goals AS ga
    FROM silver_fd_matches WHERE status = 'FINISHED'
    UNION ALL
    SELECT competition, season_start, away_team AS team, away_goals AS gf, home_goals AS ga
    FROM silver_fd_matches WHERE status = 'FINISHED'
),
totals AS (
    SELECT
        competition, season_start, team,
        COUNT(*) AS played,
        SUM(CASE WHEN gf > ga THEN 1 ELSE 0 END) AS won,
        SUM(CASE WHEN gf = ga THEN 1 ELSE 0 END) AS drawn,
        SUM(CASE WHEN gf < ga THEN 1 ELSE 0 END) AS lost,
        SUM(gf) AS goals_for,
        SUM(ga) AS goals_against,
        SUM(gf) - SUM(ga) AS goal_diff,
        SUM(CASE WHEN gf > ga THEN 3 WHEN gf = ga THEN 1 ELSE 0 END) AS points
    FROM results
    GROUP BY competition, season_start, team
)
SELECT
    competition, season_start,
    ROW_NUMBER() OVER (
        PARTITION BY competition, season_start
        ORDER BY points DESC, goal_diff DESC, goals_for DESC, team ASC
    ) AS position,
    team, played, won, drawn, lost, goals_for, goals_against, goal_diff, points
FROM totals
