# Jobs

The scheduler runs five jobs, each with its own run rows
(`pipeline_runs.job_name`), lock and warnings:

| Job | Default schedule | Collects | Writes |
| --- | --- | --- | --- |
| `players_hourly` | every hour at :07 | Valve top-100 chart, direct lookups for tracked games outside it, daily-peak leaderboard, the running Steam event on the Store's front page; games in the chart or leaderboard join the catalog (`CATALOG_FROM_VALVE_CHARTS`) | `player_observations`, `player_daily`, `most_played_daily`, `store_events`, `games` |
| `player_counts_hourly` | every hour at :10 | Valve's current player count, one request per game: up to `PLAYER_COUNTS_HOURLY_GAMES` games every hour, every other catalog game once a day (`PLAYER_COUNTS_DAILY`) | `player_observations`, `player_daily` |
| `catalog_daily` | 20:00 | `STEAMSPY_PAGES` SteamSpy catalog pages and `appdetails` for tracked games off them, every `STEAMSPY_PAGE_INTERVAL_DAYS`; tracked apps added to the catalog; Store prices for all catalog games | `games`, `game_metric_snapshots`, `game_price_history` |
| `refresh_hourly` | every hour at :37 | Store details (names, companies, genres, …) and SteamSpy tags for a slice of the catalog, so every game is refreshed every `DETAILS_REFRESH_DAYS`; Steam review summaries for a slice, so every game gets one every `REVIEWS_REFRESH_DAYS` (`QUIET_REVIEWS_REFRESH_DAYS` for games whose total stopped changing; once a month for games the Store no longer sells that Steam has no summary for) | `game_details` and normalized dimensions, `review_observations` |
| `reviews_daily` | 20:30 | Steam review summaries, review histograms and news for tracked games | `review_observations`, `review_rollups`, `review_reconciliation`, `game_events` |

Times are in `PIPELINE_TIMEZONE` (default `Europe/Prague`). Hourly runs are
scheduled in UTC, so they stay exactly one hour apart across DST changes;
daily runs keep their wall-clock time. Jobs run one at a time; when several
are due together they run in this order: catalog, players, player counts,
refresh, reviews. A failing job is logged and
the others continue.

`catalog_daily` makes sure every tracked game has a `games` row, which player
and review observations need. A tracked game that is not on the configured
SteamSpy page is fetched with SteamSpy `request=appdetails`, one request per
game with a pause of just over one second before each (SteamSpy's limit is
one such request per second). The result is shaped like a page row, so the
game gets a `games` row and a snapshot. If that lookup fails, the run records
a warning and skips the game. Games in Valve's top-100 or most-played charts
join the catalog through `players_hourly` (`CATALOG_FROM_VALVE_CHARTS`).

`player_counts_hourly` fills in what `players_hourly` misses: games outside
Valve's top 100. It asks the day's list of up to
`PLAYER_COUNTS_HOURLY_GAMES` games every hour. Every catalog game also has a
fixed UTC hour, `CRC32(appid) % 24`, in which it is asked once a day. Games
already counted in the current hour are skipped.

The first run of each UTC day chooses the hourly list and saves it in
`player_hourly_roster`; later runs that day reuse it:

- A game's score is its highest *scheduled reading* (the count in its fixed
  hour) of the 7 completed UTC days before. An hourly game has more chances to
  show a high count, so counts from other hours never change a score. Games
  without a scheduled reading are not ranked.
- **Core games** (450) stay until another game scores at least 10% more; places
  that became free are filled first.
- **Explorers** (`PLAYER_COUNTS_EXPLORE_GAMES`, 50) are on the list for one
  day: games never asked hourly first, then those waiting longest, and among
  equals the highest score, raised up to twofold for growing games.
- Until one of those 7 days has scheduled readings for at least 80% of the
  catalog, the list holds the games that were in the top 100 in those days
  instead, best rank first (group `chart`).

`scripts/player_roster_report.py` reviews these choices
([`operations.md`](operations.md#review-the-hourly-player-count-games)).

The job's limits:

- Requests are 1.2 seconds apart, at most 900 a run, and a run stops after 20
  minutes or after five failed requests in a row.
- Games left out are first in their hour the next day, because the games
  longest without an answer go first.
- An HTTP 404 means that Valve has no count for the game. That is an answer,
  not a warning; the run log says how many there were.
- A run that did not get an answer from every game that was due keeps its
  counts and ends as `SUCCESS` with a warning that starts with `Player counts
  incomplete`, for example `412 of 890 games answered (473 not reached, 5
  failed)`. If no game answered at all, the run is `FAILED`.

The dashboard's "right now" figures and the top-100 figures per genre and tag
still come from the latest `players_hourly` run.

`refresh_hourly` sizes its two slices separately, because Store details and
review summaries run on separate threads against separate APIs. Each gets a
run-time budget, `REFRESH_BUDGET_MINUTES` (default 15), divided by that API's
pace: at most about 281 Store details and 750 review summaries a run. The
run warns when those slices can't keep a refresh cycle on target, with the
projected number of days
([ADR 7](adr/0007-time-budgeted-refresh-per-api.md)).

A job's lock (`steam_pipeline:<job>`) stops the same job from running twice,
for example a manual run during a scheduled one. At start, a job marks its
own leftover `RUNNING` rows as abandoned; it never touches other jobs' runs.

Since v1.2.0 SteamSpy is a reference, not the core source
([ADR 5](adr/0005-replace-steamspy-as-catalog-source.md)): a catalog page
that fails twice is a warning, and prices still run. Valve, Store and
SteamSpy failures degrade a run instead of aborting it: the run still ends as
`SUCCESS`, and each problem is logged and stored in
`pipeline_runs.warning_message` (up to 2,000 characters).

- Top-100 chart fails: every tracked app falls back to a direct player
  lookup, so those rows have no rank and no source timestamp.
- A player or review lookup fails for an app: that app has no row for the
  run.
- The daily-peak leaderboard fails: the players run keeps its observations.

Every source, including candidates for future phases, is documented in
[`docs/sources.md`](sources.md) with its fields, timestamp meaning,
freshness, rate limit and caveats. Recorded example responses are in
`tests/fixtures/sources/`. Requests per job and source are budgeted in
[`docs/request_budget.md`](request_budget.md); optimisations made from
the run step timings are logged in
[`docs/optimizations.md`](optimizations.md).
