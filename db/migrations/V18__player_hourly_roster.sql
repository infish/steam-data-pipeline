-- The games player_counts_hourly asks for every hour, one fixed list per UTC
-- day, with the figures each game was chosen by (src/jobs/player_roster.py).
CREATE TABLE player_hourly_roster (
    roster_date DATE NOT NULL,
    appid INT UNSIGNED NOT NULL,
    -- core: ranked regulars. explore: ranked games on the list for one day.
    -- chart: recent top-100 games, used until the catalog has been sampled.
    roster_group VARCHAR(10) NOT NULL,
    -- Highest scheduled reading in the 7 days before; NULL for chart games.
    score INT UNSIGNED NULL,
    -- How many of those 7 days have a scheduled reading.
    coverage_days TINYINT UNSIGNED NOT NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (roster_date, appid),
    -- When each game was last on a list.
    INDEX idx_player_hourly_roster_app_date (appid, roster_date),
    CONSTRAINT chk_player_hourly_roster_group
        CHECK (roster_group IN ('core', 'explore', 'chart')),
    CONSTRAINT fk_player_hourly_roster_game
        FOREIGN KEY (appid) REFERENCES games(appid)
);
