-- The events Steam's front page showed (the Winter Sale, for example), as
-- seen by players_hourly once an hour. One row per event: ended_at is set by
-- the first check that no longer finds it, and stays NULL while it runs.
-- The dashboard shows the running event's art behind its pages.
CREATE TABLE store_events (
    event_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    art_url VARCHAR(500) NOT NULL,
    art_mobile_url VARCHAR(500) NULL,
    first_seen_at DATETIME(6) NOT NULL,
    last_seen_at DATETIME(6) NOT NULL,
    ended_at DATETIME(6) NULL,
    INDEX idx_store_events_last_seen (last_seen_at)
);
