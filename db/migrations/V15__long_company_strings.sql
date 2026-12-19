-- SteamSpy's developer, publisher and genre strings have no length limit:
-- catalog_daily run 3311 (19 Dec 2026) failed with MySQL 1406 "Data too
-- long for column 'developer'" on a game listing more than 500 characters
-- of companies. TEXT keeps the whole raw string. Parsed company names stay
-- VARCHAR(255) in companies; parsing.names cuts a longer single name.
ALTER TABLE games
    MODIFY developer TEXT NULL,
    MODIFY publisher TEXT NULL,
    MODIFY genre TEXT NULL;
