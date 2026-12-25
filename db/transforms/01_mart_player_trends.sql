-- mart_player_trends
-- Grain: one row per game per UTC day with player data.
-- Sources: player_daily (hourly player_observations rolled up per day), games.
-- Refresh: after every job, incrementally: the newest day and the two days
-- before it, because a new count changes its own day, or the day before just
-- after midnight, and that can change whether the day before it was an exit.
-- When earlier builds failed, it starts two days before the mart's own newest
-- day instead, so no day is left out. Reprocessing (@mart_full_rebuild = 1),
-- an empty mart, and rows from before measured_hours existed (migration V17)
-- rebuild everything. Last, a renamed game's older rows take its current
-- name, as a full rebuild would give them.
--
-- Kinds of days, by the distinct UTC hours with a count:
--   full            at least 20 hours
--   scheduled-only  1 hour, and it is the game's fixed hour (scheduled_only)
--   partial         any other day
-- The 7-day average and volatility use full days only: the average of a
-- partly measured day covers only the hours that were measured. Volatility is
-- the coefficient of variation of the daily average over the last 7 days, in
-- percent, and needs two full days.
-- Day-over-day and week-over-week changes compare the calendar day 1 or 7
-- days earlier, like with like: the peaks of two full days, or the scheduled
-- readings of two scheduled-only days. Any other pair is NULL, so a game that
-- moves between hourly and once a day does not look like a climb or a fall.
-- A game is in the top 100 on a day when any observation that day came from
-- Valve's top-100 chart (best_rank is set). Entries and exits are flagged only
-- when the chart was collected on the neighbouring day (some game has a rank),
-- so gaps in collection are not mistaken for movements.
-- A plain SELECT ... INTO, not SET @x = (SELECT ...): see
-- 03_mart_review_trends.
-- The 7-day values of the first rebuilt day need the days before it, so
-- reading starts 9 days earlier.
SELECT first_day, first_day - INTERVAL 9 DAY
INTO @player_trends_from, @player_trends_read_from
FROM (
    SELECT IF(
        @mart_full_rebuild = 1 OR NOT EXISTS (
            SELECT 1
            FROM mart_player_trends
            WHERE observation_date = (
                      SELECT MAX(observation_date) FROM mart_player_trends
                  )
              AND measured_hours > 0
        ),
        DATE('2000-01-01'),
        LEAST(
            MAX(observation_date),
            (SELECT MAX(observation_date) FROM mart_player_trends)
        ) - INTERVAL 2 DAY
    ) AS first_day
    FROM player_daily
) AS rebuilt;

DELETE FROM mart_player_trends
WHERE observation_date >= @player_trends_from;

INSERT INTO mart_player_trends (
    appid, observation_date, name, peak_players, avg_players,
    avg_players_7d, peak_change_pct_dod, peak_change_pct_wow, best_rank,
    rank_change_dod, in_top100, days_in_top100, entered_top100,
    exited_top100, volatility_7d_pct, measured_hours, scheduled_players,
    scheduled_only
)
WITH daily AS (
    SELECT
        appid,
        observation_date,
        peak_players,
        avg_players,
        best_rank,
        best_rank IS NOT NULL AS in_top100,
        measured_hours,
        scheduled_players,
        measured_hours >= 20 AS full_day,
        measured_hours = 1 AND scheduled_players IS NOT NULL
            AS scheduled_only,
        -- The number a day is compared by; NULL on partial days.
        CASE
            WHEN measured_hours >= 20 THEN CAST(peak_players AS SIGNED)
            WHEN measured_hours = 1 THEN CAST(scheduled_players AS SIGNED)
        END AS comparable_players
    FROM player_daily
    WHERE observation_date >= @player_trends_read_from
),
collected_days AS (
    SELECT DISTINCT observation_date
    FROM daily
    WHERE in_top100
),
windowed AS (
    SELECT
        daily.*,
        AVG(IF(full_day, avg_players, NULL)) OVER last_7_days
            AS avg_players_7d,
        STDDEV_POP(IF(full_day, avg_players, NULL)) OVER last_7_days
            AS stddev_7d,
        SUM(full_day) OVER last_7_days AS full_days_in_window,
        SUM(in_top100 AND observation_date >= @player_trends_from) OVER (
            PARTITION BY appid
            ORDER BY observation_date
            ROWS UNBOUNDED PRECEDING
        ) AS rebuilt_days_in_top100
    FROM daily
    WINDOW last_7_days AS (
        PARTITION BY appid
        ORDER BY observation_date
        RANGE BETWEEN INTERVAL 6 DAY PRECEDING AND CURRENT ROW
    )
)
SELECT
    today.appid,
    today.observation_date,
    games.name,
    today.peak_players,
    today.avg_players,
    ROUND(today.avg_players_7d, 2),
    IF(
        yesterday.scheduled_only = today.scheduled_only,
        ROUND(
            (today.comparable_players - yesterday.comparable_players)
            / NULLIF(yesterday.comparable_players, 0) * 100,
            2
        ),
        NULL
    ),
    IF(
        last_week.scheduled_only = today.scheduled_only,
        ROUND(
            (today.comparable_players - last_week.comparable_players)
            / NULLIF(last_week.comparable_players, 0) * 100,
            2
        ),
        NULL
    ),
    today.best_rank,
    CAST(yesterday.best_rank AS SIGNED) - CAST(today.best_rank AS SIGNED),
    today.in_top100,
    today.rebuilt_days_in_top100 + COALESCE(
        -- The count so far: the game's last row before the rebuilt days,
        -- through the primary key.
        (
            SELECT earlier.days_in_top100
            FROM mart_player_trends AS earlier
            WHERE earlier.appid = today.appid
              AND earlier.observation_date < @player_trends_from
            ORDER BY earlier.observation_date DESC
            LIMIT 1
        ),
        0
    ),
    today.in_top100
        AND NOT COALESCE(yesterday.in_top100, FALSE)
        AND previous_day.observation_date IS NOT NULL,
    today.in_top100
        AND NOT COALESCE(tomorrow.in_top100, FALSE)
        AND next_day.observation_date IS NOT NULL,
    IF(
        today.full_days_in_window >= 2,
        ROUND(today.stddev_7d / NULLIF(today.avg_players_7d, 0) * 100, 2),
        NULL
    ),
    today.measured_hours,
    today.scheduled_players,
    today.scheduled_only
FROM windowed AS today
JOIN games ON games.appid = today.appid
LEFT JOIN daily AS yesterday
    ON yesterday.appid = today.appid
   AND yesterday.observation_date = today.observation_date - INTERVAL 1 DAY
LEFT JOIN daily AS last_week
    ON last_week.appid = today.appid
   AND last_week.observation_date = today.observation_date - INTERVAL 7 DAY
LEFT JOIN daily AS tomorrow
    ON tomorrow.appid = today.appid
   AND tomorrow.observation_date = today.observation_date + INTERVAL 1 DAY
LEFT JOIN collected_days AS previous_day
    ON previous_day.observation_date = today.observation_date - INTERVAL 1 DAY
LEFT JOIN collected_days AS next_day
    ON next_day.observation_date = today.observation_date + INTERVAL 1 DAY
WHERE today.observation_date >= @player_trends_from;

-- The rename step of 03_mart_review_trends, which explains it.
UPDATE mart_player_trends AS mart
JOIN (
    SELECT games.appid, games.name
    FROM games
    JOIN mart_player_trends AS older
        ON older.appid = games.appid
       AND older.observation_date = (
           SELECT MAX(earlier.observation_date)
           FROM mart_player_trends AS earlier
           WHERE earlier.appid = games.appid
             AND earlier.observation_date < @player_trends_from
       )
    WHERE NOT (older.name <=> games.name)
    GROUP BY games.appid, games.name
) AS renamed ON renamed.appid = mart.appid
SET mart.name = renamed.name
WHERE mart.observation_date < @player_trends_from;
