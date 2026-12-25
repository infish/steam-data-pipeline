-- How completely each player day was measured, so a partly measured day is
-- never shown as a full one, and one comparable reading per game per day.

ALTER TABLE player_daily
    -- Distinct UTC hours with a count. 0 on days whose hourly rows were
    -- already deleted when this migration ran: not known, treated as partial.
    ADD COLUMN measured_hours TINYINT UNSIGNED NOT NULL DEFAULT 0
        AFTER observation_count,
    -- The latest count in the game's fixed UTC hour, CRC32(appid) % 24.
    -- NULL when that hour has no count.
    ADD COLUMN scheduled_players INT UNSIGNED NULL
        AFTER measured_hours;

-- Fill both from the hourly rows still stored (90 days). Later runs fill
-- them in rebuild_player_daily (src/jobs/players.py), by the same rules.
UPDATE player_daily AS daily
JOIN (
    SELECT
        appid,
        observation_date,
        COUNT(DISTINCT utc_hour) AS measured_hours,
        MAX(IF(utc_hour = CRC32(appid) % 24 AND newest_in_hour = 1,
               current_players, NULL)) AS scheduled_players
    FROM (
        SELECT
            appid,
            current_players,
            DATE(COALESCE(source_measured_at, collected_at))
                AS observation_date,
            HOUR(COALESCE(source_measured_at, collected_at)) AS utc_hour,
            ROW_NUMBER() OVER (
                PARTITION BY
                    appid,
                    DATE(COALESCE(source_measured_at, collected_at)),
                    HOUR(COALESCE(source_measured_at, collected_at))
                ORDER BY COALESCE(source_measured_at, collected_at) DESC,
                         run_id DESC
            ) AS newest_in_hour
        FROM player_observations
    ) AS measured
    GROUP BY appid, observation_date
) AS hourly
    ON hourly.appid = daily.appid
   AND hourly.observation_date = daily.observation_date
SET daily.measured_hours = hourly.measured_hours,
    daily.scheduled_players = hourly.scheduled_players;


-- The next build sees measured_hours = 0 and rebuilds the whole table.
ALTER TABLE mart_player_trends
    MODIFY COLUMN avg_players_7d DECIMAL(12,2) NULL,
    ADD COLUMN measured_hours TINYINT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN scheduled_players INT UNSIGNED NULL,
    ADD COLUMN scheduled_only BOOLEAN NOT NULL DEFAULT FALSE,
    ADD INDEX idx_mart_player_trends_date (observation_date);
