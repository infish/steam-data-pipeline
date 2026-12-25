-- mart_tag_summary
-- Grain: one row per SteamSpy user tag with at least one game.
-- Sources: game_tags, tags, game_details (Store), review_observations
-- (each game's latest Steam review summary), player_observations and
-- pipeline_runs (latest players_hourly run), games.
-- Refresh: rebuilt after every job.
-- Same measures as mart_genre_summary, plus the tag's total SteamSpy votes.
DELETE FROM mart_tag_summary;

INSERT INTO mart_tag_summary (
    tag_id, tag, game_count, total_votes, avg_review_score, top100_games,
    top100_current_players, released_before_2015, released_2015_2019,
    released_2020_or_later, release_unknown, windows_games, mac_games,
    linux_games
)
WITH latest_players AS (
    SELECT appid, current_players
    FROM player_observations
    WHERE source = 'top100'
      AND run_id = (
          SELECT MAX(run_id) FROM pipeline_runs
          WHERE job_name = 'players_hourly' AND status = 'SUCCESS'
      )
),
game_facts AS (
    SELECT
        games.appid,
        -- The latest Steam review summary of the game, through the
        -- (appid, collected_at) index; a join on a derived "latest per
        -- game" table grew quadratically (docs/optimizations.md, entry 6).
        (
            SELECT reviews.review_score_percent
            FROM review_observations AS reviews
            WHERE reviews.appid = games.appid
            ORDER BY reviews.collected_at DESC, reviews.observation_id DESC
            LIMIT 1
        ) AS review_score_percent,
        YEAR(details.release_date) AS release_year,
        COALESCE(details.platform_windows, FALSE) AS on_windows,
        COALESCE(details.platform_mac, FALSE) AS on_mac,
        COALESCE(details.platform_linux, FALSE) AS on_linux,
        latest_players.current_players
    FROM games
    LEFT JOIN game_details AS details
        ON details.appid = games.appid
    LEFT JOIN latest_players
        ON latest_players.appid = games.appid
)
SELECT
    tags.tag_id,
    tags.name,
    COUNT(*),
    SUM(game_tags.votes),
    ROUND(AVG(facts.review_score_percent), 2),
    COUNT(facts.current_players),
    COALESCE(SUM(facts.current_players), 0),
    COUNT(CASE WHEN facts.release_year < 2015 THEN 1 END),
    COUNT(CASE WHEN facts.release_year BETWEEN 2015 AND 2019 THEN 1 END),
    COUNT(CASE WHEN facts.release_year >= 2020 THEN 1 END),
    COUNT(CASE WHEN facts.release_year IS NULL THEN 1 END),
    COUNT(CASE WHEN facts.on_windows THEN 1 END),
    COUNT(CASE WHEN facts.on_mac THEN 1 END),
    COUNT(CASE WHEN facts.on_linux THEN 1 END)
FROM game_tags
JOIN tags ON tags.tag_id = game_tags.tag_id
JOIN game_facts AS facts ON facts.appid = game_tags.appid
GROUP BY tags.tag_id, tags.name;
