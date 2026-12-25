# Data model

The tables the pipeline writes, layer by layer. Column-level detail is generated in [`data_dictionary.md`](data_dictionary.md); how tables feed each other is in [`lineage.md`](lineage.md).

## `games`

Relatively stable game metadata:

- App ID and name
- Developer and publisher
- Languages and genre as raw SteamSpy strings (empty for games loaded from the
  SteamSpy catalog page, which does not include these fields; use the
  normalized tables below instead)
- First and most recent appearance in the extraction

## Normalized dimensions

Loaded by `catalog_daily` and `refresh_hourly`. Lookup tables hold each value once; bridge tables
link games to them.

- `companies`, `game_developers`, `game_publishers`: split from SteamSpy's
  developer and publisher strings for every loaded game on every run
  (`position` keeps SteamSpy's order). The splitting rule is a heuristic,
  documented in [`docs/sources.md`](sources.md#parsing-rules).
- `game_details`: Steam Store type, release date (and its original text),
  coming-soon flag, free-to-play flag, required age, Metacritic score,
  Windows/Mac/Linux flags, recommendation count, `store_available`, and when
  the details and tags were last fetched.
- `genres` + `game_genres`, `categories` + `game_categories`: the Store's
  genre and category IDs and English names.
- `languages` + `game_languages`: supported languages, with `full_audio`.
- `tags` + `game_tags`: SteamSpy user tags with their vote counts.

`refresh_hourly` refreshes Store details and tags for a slice of the catalog
every hour, games that have gone longest without a refresh first (new games
before all others), so every game is refreshed every `DETAILS_REFRESH_DAYS`
(7). A failed refresh keeps the previous values and adds a run warning; a
game the Store no longer returns is marked `store_available = FALSE` and keeps
its last known details.

## `game_price_history` and `game_price_summary`

Each catalog run checks the price of every catalog game in batches of 200
(`filters=price_overview`, country `STEAM_STORE_COUNTRY`) and keeps a Type 2
history: one row per price version per game and country, with `valid_from`,
`valid_to` and `is_current`. A changed price closes the current version and
opens a new one; an unchanged price writes nothing. `price_state` records
`priced`, `no_price` (sold without a price, such as free to play) or
`unavailable` (the Store returned no data), so a free-to-paid change or a
removal from sale is a version like any other. Amounts are in the currency's
minor unit (cents for USD) and are never compared across currencies.

The `game_price_summary` view adds, per game and country: the current price
and discount, whether the game is on sale, the lowest price recorded (in the
latest currency), the number of discount events (a version that starts a
discount after a full-price one), and the days since the last discount ended.

Reprocessing a catalog run does not replay its price check, because price
history only moves forward.

## `game_metric_snapshots`

Append-only SteamSpy values for each pipeline run. `snapshot_time` is the
collection time; SteamSpy does not expose the underlying source measurement
time:

- Owner estimate range and midpoint
- Positive and negative reviews
- Review score
- Lifetime and recent playtime
- SteamSpy-reported `ccu` (the source measurement time is unknown)
- Current and original price
- Discount percentage

## `player_observations`, `player_daily`, `player_hourly_roster`, `most_played_daily`

Collected by the hourly jobs `players_hourly` and `player_counts_hourly`:

- `player_observations`: one row per game per run, with current players,
  rank, `collected_at`, Valve's `source_measured_at` (top-100 feed only), and
  `source` (`top100` or `direct`). Rows older than
  `PLAYER_HOURLY_RETENTION_DAYS` (default 90) are deleted.
- `player_daily`: per game and UTC day, the peak, average and minimum players,
  the number of observations, the distinct UTC hours with a count
  (`measured_hours`), the count in the game's fixed hour
  (`scheduled_players`) and the best rank. The days touched by each run
  are recomputed after it; rollups are kept forever.
- `player_hourly_roster`: the games `player_counts_hourly` asks for every
  hour, one fixed list per UTC day, with each game's group (`core`, `explore`
  or `chart`), score and days with a scheduled reading. Kept forever, because
  the newest core list and each game's last day on a list decide the next one.
- `most_played_daily`: Valve's daily-peak leaderboard (top 100 by peak
  players, with last week's rank) for the previous complete UTC day. It is not
  limited to catalog games.

Games in the top-100 or most-played charts join the catalog
(`CATALOG_FROM_VALVE_CHARTS`). Tracked games outside the top 100 get a direct
player lookup.

## `review_observations`

Collected by `refresh_hourly` for every catalog game (a slice each hour, so
each game gets one about every `REVIEWS_REFRESH_DAYS`) and by `reviews_daily`
for the games in `STEAM_TRACKED_APPIDS`: Steam review totals across all languages and purchase
types (including off-topic activity), the positive share, and Steam's rating
(`review_score`, `review_score_desc`, e.g. "Very Positive"), with
`collected_at`.

## `review_rollups`, `review_reconciliation`, `game_events`

Also collected by `reviews_daily` for the tracked games:

- `review_rollups`: up and down review counts per month for each game's whole
  life, and per day for the last 30 days, from Steam's review histogram. The
  dates are the source's own (the first day of each period, UTC), so this is
  real history, not values reconstructed from daily snapshots. The current
  month and day are marked `is_partial`. Rows are upserted by game, rollup
  type and period, and an older fetch never overwrites a newer one.
- `review_reconciliation`: each run compares the histogram's monthly totals
  with that run's review summary. The two endpoints count different review
  sets (Phase 10 found totals differing by up to 15%), so the count
  difference is only recorded; the positive share must agree within 2
  percentage points, or the run gets a warning.
- `game_events`: Steam news and update posts with their publication time,
  feed, `is_patch_notes` (Steam's `patchnotes` tag) and `is_developer_post`
  (the developer's own announcements, as opposed to press articles). Each
  news `gid` is stored once; later runs add only new ones. Article text is not
  stored.

## `store_events`

Collected by `players_hourly`: the Steam events shown on the Store's front
page, one row per event with its name, the addresses of its art, and when it
was first and last seen. The first check that no longer finds an event sets
`ended_at`. The same name seen again within 30 days continues the same row;
after that it is a new event (next year's Winter Sale). Checks run hourly, so
the times are up to an hour late. The dashboard shows the running event's art
behind its pages.

## `steam_game_measurements` (read-only)

The combined player and review measurements of the single daily run used
before the job split. Its rows were copied into `player_observations` and
`review_observations`; the table is kept unchanged for audit and is no longer
written.

## `raw_api_responses`

The raw landing layer. Every API request the pipeline makes is recorded here
**before** anything parses it, and parsers read the stored copy rather than
the live response:

- source, endpoint, request parameters (JSON) and their hash, HTTP status,
  fetch time (UTC), and any connection error;
- the response body, zlib-compressed, with its SHA-256 and uncompressed size.

When a response is byte-identical to the previous one for the same source and
request, only its metadata is stored, with `is_duplicate_of` pointing at the
row that holds the body. A long run of duplicates is therefore a cheap,
built-in sign of a stale source.

Bodies older than `RAW_RETENTION_DAYS` (default 30) are removed at the end of
each catalog run; metadata rows are kept forever. The exception is
`valve_current_players`, about 21,300 requests a day: its rows are deleted
completely at that age (ADR 8). A body or row that a newer duplicate still
points to is kept until that duplicate is old enough too.

## `pipeline_runs`

Operational audit information, one row per job run:

- Job (`job_name`: `catalog_daily`, `players_hourly`, `refresh_hourly`,
  `reviews_daily`, `backfill`, or `daily_legacy` for runs before the job
  split)
- Start and finish timestamps
- Status
- Rows extracted and loaded (`rows_extracted`, `rows_loaded`)
- Observations loaded (`measurements_loaded`; runs before the job split were
  backfilled from `steam_game_measurements`)
- Rows rejected by validation (`rows_rejected`); before this column existed,
  any invalid row failed the whole run, so historical runs show 0
- Failure message, and a separate `warning_message` for runs that succeeded
  with degraded input

## `run_steps`

How long each step of a run took, one row per step: the run's phases
(`setup`, `job`, `finish`, `marts`, `checks`), the job's own steps inside
`job` (for example `fetch_catalog`, `store_details_and_tags`, `prices`), each
mart and each group of data checks. Per step: duration, the part spent
waiting between API requests on purpose (`wait_ms`), API requests made and,
where reported, rows written. A failed run keeps its steps up to the one
that failed. The dashboard's **Steps** tab on Pipeline shows them.

SteamSpy rows are validated before loading. Problems with the whole response
fail the run: an empty response, missing columns, or duplicate app IDs.
Problems with a single row reject only that row: a missing or empty name, a
missing or malformed `owners` range, negative counts, a review score outside
0-100, or review totals that do not add up. Rejected rows are not loaded. The
run logs the first 20 rejected app IDs with their reasons, stores the count in
`rows_rejected`, and adds a short summary to `warning_message`. If more than
`PIPELINE_MAX_REJECTED_PERCENT` of rows are rejected, the run fails instead,
because that usually means the source format changed.

Only one run of a job can be active at a time. Each run takes the MySQL named
lock `steam_pipeline:<job>` before it creates a run row; if another run of the
same job holds the lock, the new run logs a warning and exits without creating
a row. While holding the lock, a run marks its job's leftover `RUNNING` rows as
`FAILED` with `error_message = 'Abandoned: process ended before completion'`.
Their `finished_at` stays empty because the process never finished. This
covers runs interrupted by a crash or container restart.

If recording a failure itself fails (for example, the database connection is
lost), the pipeline logs that secondary error and re-raises the original one.

All database timestamps are stored in UTC. The dashboard converts displayed run times to `Europe/Prague`.

## SQL analytics

The project includes views for:

- Latest successful pipeline run
- Current metrics from that run
- Top games by estimated owners
- Best-reviewed games
- Games with the highest SteamSpy-reported CCU
- Free, paid and unknown-price comparisons
- Publisher summaries
- Historical game trends
- Changes between consecutive snapshots using `LAG()`
- Daily pipeline reliability per job
- Current price, lowest price and discount history per game
  (`game_price_summary`)

The richer derived metrics live in the [analytics marts](marts.md).

Views contain reusable analytical logic. Final dashboard queries control sorting and row limits explicitly.
