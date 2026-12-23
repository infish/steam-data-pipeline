# Jobs

The scheduler runs four jobs, each with its own run rows
(`pipeline_runs.job_name`), lock and warnings:

| Job | Default schedule | Collects | Writes |
| --- | --- | --- | --- |
| `players_hourly` | every hour at :07 | Valve top-100 chart, direct lookups for tracked games outside it, daily-peak leaderboard, the running Steam event on the Store's front page; games in the chart or leaderboard join the catalog (`CATALOG_FROM_VALVE_CHARTS`) | `player_observations`, `player_daily`, `most_played_daily`, `store_events`, `games` |
| `catalog_daily` | 20:00 | `STEAMSPY_PAGES` SteamSpy catalog pages and `appdetails` for tracked games off them, every `STEAMSPY_PAGE_INTERVAL_DAYS`; tracked apps added to the catalog; Store prices for all catalog games | `games`, `game_metric_snapshots`, `game_price_history` |
| `refresh_hourly` | every hour at :37 | Store details (names, companies, genres, …) and SteamSpy tags for a slice of the catalog, so every game is refreshed every `DETAILS_REFRESH_DAYS`; Steam review summaries for a slice, so every game gets one every `REVIEWS_REFRESH_DAYS` (`QUIET_REVIEWS_REFRESH_DAYS` for games whose total stopped changing; once a month for games the Store no longer sells that Steam has no summary for) | `game_details` and normalized dimensions, `review_observations` |
| `reviews_daily` | 20:30 | Steam review summaries, review histograms and news for tracked games | `review_observations`, `review_rollups`, `review_reconciliation`, `game_events` |

Times are in `PIPELINE_TIMEZONE` (default `Europe/Prague`). Hourly runs are
scheduled in UTC, so they stay exactly one hour apart across DST changes;
daily runs keep their wall-clock time. Jobs run one at a time; when several
are due together they run in the order above. A failing job is logged and
the others continue.

`catalog_daily` makes sure every tracked game has a `games` row, which player
and review observations need. A tracked game that is not on the configured
SteamSpy page is fetched with SteamSpy `request=appdetails`, one request per
game with a pause of just over one second before each (SteamSpy's limit is
one such request per second). The result is shaped like a page row, so the
game gets a `games` row and a snapshot. If that lookup fails, the run records
a warning and skips the game. Games in Valve's top-100 or most-played charts
join the catalog through `players_hourly` (`CATALOG_FROM_VALVE_CHARTS`).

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
