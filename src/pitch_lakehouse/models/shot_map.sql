-- depends_on: silver.shots, silver.matches, silver.players
SELECT
    s.event_id, s.match_id, m.match_date, s.team,
    CASE WHEN s.team = m.home_team THEN m.away_team ELSE m.home_team END AS opponent,
    COALESCE(p.nickname, s.player) AS player,
    s.minute, s.x, s.y, s.xg, s.outcome, s.body_part,
    s.outcome = 'Goal' AS is_goal
FROM silver_shots s
JOIN silver_matches m ON s.match_id = m.match_id
LEFT JOIN silver_players p ON s.player_id = p.player_id AND s.team = p.team
WHERE s.period < 5
