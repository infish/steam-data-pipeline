# Data observability

After every successful job, the pipeline rebuilds the analytics marts, runs
that job's checks below, and stores every result in `data_quality_results`
(`check_name`, `target`, `run_id`, `status`, `observed_value`, `threshold`,
`details`, `checked_at`). Status is `pass`, `warn` or `fail`.

A `fail` **never deletes or blocks data**. It adds a line to the run's
`warning_message`, which the dashboard shows. A `warn` is stored and shown on
the pipeline-health page, but does not touch the run. The code is in
`src/quality/checks.py`; the thresholds are heuristics chosen for this
pipeline and can be tuned there.

## Which job runs which check

Every check belongs to the job that produces its data, and runs only after
that job: catalog and price checks after `catalog_daily`, Store details,
tag and review-summary checks after `refresh_hourly`, player checks after
`players_hourly`, player coverage after `player_counts_hourly`,
review-history checks after `reviews_daily`. A few checks guard
the pipeline as a whole and run after every job: volume of
`data_quality_results` and `run_steps`, and `no_stuck_runs`.

**Freshness** is the exception. It runs after every job as a watchdog, so a
job that stops running is noticed by the others. A stale source of another
job is stored, but it does not become a warning on the current run: the
hourly players run should not report "warnings" because the catalog is
stale.

So one problem is reported once per run of the job responsible, not by every
run. The dashboard counts a check as failing when its **latest** result is
`fail`, not by counting stored rows. The owner of each source is
`SOURCE_JOBS` in `src/quality/checks.py`, and the owner of each invariant is
listed in `INVARIANTS`.

## Freshness

The newest successful (`HTTP 200`) raw response per source must be younger
than 1.5 times the source's expected interval. A source that has never been
fetched successfully is a `warn` (normal right after a fresh install).

| Source | Expected interval | Fails after |
| --- | --- | --- |
| `valve_top_concurrent`, `valve_most_played` | 1 h | 1.5 h |
| `store_appdetails`, `steam_review_summary` (slices every hour, ADR 6) | 1 h | 1.5 h |
| `store_prices`, `steam_review_histogram`, `steam_news` | 24 h | 36 h |
| `steamspy_all` | `STEAMSPY_PAGE_INTERVAL_DAYS` × 24 h (7 days) | 1.5 × that (10.5 days) |

`valve_current_players` and `steamspy_appdetails` are fetched only when
needed (games due that hour outside the top 100, backfills, tag refreshes),
so their freshness is not checked; [player coverage](#player-coverage) covers
the first. Nor is that of `steam_front_page`: it only
chooses the art behind the dashboard, and a page that cannot be read is a
warning on the `players_hourly` run.

## Volume

For `player_observations`, `review_observations`, `data_quality_results`
and `run_steps`, the row count of the last **complete** UTC day is compared
with the median of the 7 days before it. Outside ±30% is a `warn`; zero
rows when the baseline is not zero is a `fail`. Today's partial count is
never used, because it would always look low in the morning. With fewer
than 3 earlier days of data there is no baseline, and no result is stored.

A finished day's count does not change, so each day is judged **once**, by
the first run after midnight UTC. Before v1.2.4 every run judged it again,
so one unusual day showed up as about 50 identical warnings ("Times, 7 d").

`raw_api_responses` has no volume check since v1.2.4. How many requests a
day the pipeline makes follows its schedule, which varies by design: quiet
games are asked less often, and a run after an outage catches up at the
full slice. Its count also stayed normal during the one real outage, when a
switched-off endpoint's redirect was stored as an answer (2026-10-23). The
raw layer is checked per source instead: freshness, schema drift and the
duplicate rate.

## Player coverage

`player_coverage` (after `player_counts_hourly`) asks whether the last
**complete** UTC day has a count in the fixed hour, the *scheduled reading*,
for enough games. A run that was cut short warns by itself, but the next good
run hides that; this result stays for the day.

| Target | Games |
| --- | --- |
| `all games` | every game known before that day |
| `500 most reviewed games` | the 500 of them with the most Steam reviews |

Below 97% is a `warn`, below 80% a `fail`. The two targets are judged
separately, because a gap among the most reviewed games matters most and
hardly moves the share of the whole catalog. Games whose latest answer by the
end of that day was a 404 (Valve has no count) are left out.

- Like volume, a day is judged **once**, by the first run after midnight UTC.
- One lost hour is about 4% of the catalog (about 95.8% is left), so the
  warning level is above that. The observed value shows the share, for example
  "95.8% (9,390 of 9,800 games)".
- When `PLAYER_COUNTS_DAILY` is switched on, the day before and the first,
  partial day fail once each. Nothing is judged while it is off.

## Staleness

- **SteamSpy fields unchanged** (`game_metric_snapshots`): the share of 12
  SteamSpy values per game (owner range, reviews, playtimes, `ccu`, prices)
  that did not change between the last two catalog runs. 95% or more is a
  `warn`: SteamSpy is frozen, and `details` says since when ("frozen since
  at least 2026-09-01"), dated from the oldest result in the current run of
  frozen results. When the share drops below 95% after a frozen run, the
  result passes and `details` notes that SteamSpy is changing again.
  SteamSpy has been frozen since at least September 2026
  ([sources.md](sources.md#steamspy-catalog-page)). The pipeline cannot fix
  that, so since v1.2.0 the check no longer has a `fail` level, which used
  to add a warning to every catalog run. The dashboard labels SteamSpy
  figures as frozen while the latest result is not `pass`.
- **SteamSpy download size** (`steamspy_snapshot_size`,
  `game_metric_snapshots`, after `catalog_daily`): how many games the
  latest SteamSpy download loaded, against the median of the up to 4
  downloads before it. Below 80% of that median is a `warn`; the observed
  value reads "2,260 games (67% of the 4-week median)", and `details` adds
  how many of the requested games (`STEAMSPY_PAGES` × 1,000) came back.
  Short pages already warn one by one in the run; this check catches the
  download shrinking over the weeks (about 3,400 to about 2,260 games in
  late 2026, [sources.md](sources.md#steamspy-catalog-page)). There is no
  `fail` level, because the pipeline cannot make SteamSpy send whole pages,
  and no result is stored with fewer than 3 earlier downloads.
- **Raw duplicate rate** (per source): the share of the last 24 hours'
  successful responses that repeated the previous body byte for byte
  (`raw_api_responses.is_duplicate_of`). Above 50% is a `warn` for
  `valve_top_concurrent`, `steamspy_all` and `steam_review_histogram`, where a
  repeat means a frozen feed. For other sources repeats are normal (prices
  and the daily leaderboard change rarely), so the rate is stored as
  information with status `pass`.
- **Store details refresh cycle** (`game_details`, after `refresh_hourly`):
  see [Refresh cycle](#refresh-cycle).

## Refresh cycle

`details_refresh_cycle` checks the outcome of `refresh_hourly`'s Store
details slice (ADR 7): it counts the games with Store details whose
`details_fetched_at` is older than `DETAILS_REFRESH_DAYS` (7 days).

| Status | When |
| --- | --- |
| `pass` | at most 1% of those games are older than the cycle |
| `warn` | more than 1% are older than the cycle |
| `fail` | more than 1% are older than 1.5 cycles (10.5 days) |

The observed value reads "3,000 of 9,769 games (30.71%) older than 7
days", and `details` gives the oldest game's age and how many are past 1.5
cycles. The check judges a share of the catalog, not the single oldest
game, so one game whose Store request keeps failing does not warn on its
own. It stores no result when the details refresh is off
(`DETAILS_REFRESH_DAYS=0`) or no game has details yet (a fresh install).

The run itself already warns when the plan can't meet the cycle (the lag
warning, ADR 7). This check watches what actually happened, so it also
catches slips the plan can't see, such as runs that fail or stop early.

## Schema drift

The stored answers of each source must contain the fields that
[`sources.md`](sources.md) says the pipeline relies on (for example every
row's `concurrent_in_game` in the top-100 chart). The check reads the newest
run's answers, up to 20: a change of format hits every answer, so it is a
`fail`, with the missing fields in `details`, only when **none** of them is
complete. One odd answer among complete ones passes, noted in `details`;
Steam answers some removed games with an empty review summary, for
example. Those games (no longer sold on the Store, no recent summary) are
asked only once a month, and their empty answer is logged, not a run
warning; a real failure, such as a timeout, still warns. For sources with one request per run this is the newest answer, as
before. A unit test checks that the recorded responses in
`tests/fixtures/sources/` satisfy the same rules.

## Table invariants

Every table added in Part 2 has at least one check; a unit test enforces this
for every `CREATE TABLE` in migrations V5 and later.

| Check | Target | Status on violation | Runs after |
| --- | --- | --- | --- |
| `consistent_daily_rollup`: min ≤ average ≤ peak, at least one observation | `player_daily` | fail | `players_hourly` |
| `scheduled_reading_in_range`: the reading in the game's fixed hour lies between the day's minimum and peak | `player_daily` | fail | `players_hourly` |
| `ranked_hourly_games_have_a_score`: core and explorer games have a score from 1 to 7 scheduled readings, chart games have none | `player_hourly_roster` | fail | `player_counts_hourly` |
| `recent_leaderboard_day`: newest leaderboard day at most 2 days old | `most_played_daily` | warn | `players_hourly` |
| `one_running_event`: at most one event without an end | `store_events` | fail | `players_hourly` |
| `catalog_games_have_developers` / `_publishers` | `game_developers`, `game_publishers` | fail | `catalog_daily` |
| `named_companies`, `described_genres`, `described_categories`, `named_languages`, `named_tags` | lookup tables | fail | `refresh_hourly` |
| `available_details_have_type` | `game_details` | fail | `refresh_hourly` |
| `new_games_have_store_details`: games added from Valve's charts or tracked have Store details within 3 days | `games` | warn | `refresh_hourly` |
| `genre_/category_/language_links_from_details`: links only for games with details | bridge tables | fail | `refresh_hourly` |
| `tag_links_have_fetch_time` | `game_tags` | fail | `refresh_hourly` |
| `one_current_price_version`, `ordered_price_versions` | `game_price_history` | fail | `catalog_daily` |
| `single_partial_month` | `review_rollups` | fail | `reviews_daily` |
| `latest_reconciliation_within_tolerance` | `review_reconciliation` | warn | `reviews_daily` |
| `valid_events`: a title, and not more than a day in the future | `game_events` | fail | `reviews_daily` |
| `no_stuck_runs`: no run `RUNNING` for more than 6 hours | `pipeline_runs` | fail | every job |

## Run step timing

Every run stores how long each of its steps took in `run_steps`, to find slow
or redundant work. The phases are `setup` (lock, run row, connections),
`job`, `finish` (writing the run row), `marts` and `checks`. Inside `job` are
the job's own steps, for example:

| Job | Steps |
| --- | --- |
| `catalog_daily` | `fetch_catalog`, `backfill_tracked`, `validate`, `load_games`, `load_snapshots`, `load_company_links`, `store_details_and_tags`, `prices`, `raw_retention` |
| `players_hourly` | `fetch_players`, `load_observations`, `daily_rollup`, `most_played`, `store_event`, `hourly_retention` |
| `player_counts_hourly` | `plan`, `fetch_counts`, `load_observations`, `daily_rollup` |
| `reviews_daily` | `fetch_summaries`, `load_summaries`, `histograms`, `news` |

Inside `marts` is one step per mart file plus `mart_tests`; inside `checks`
one step per check group (`freshness`, `volume` with player coverage,
`staleness`, `schema_drift`, `invariants`).

For each step the timer stores:
- `duration_ms`, wall time from a monotonic clock;
- `wait_ms`, the part spent in deliberate pauses between API requests (the
  rate-limit intervals in [`request_budget.md`](request_budget.md));
- `requests`, the API responses recorded during the step;
- `rows_affected`, where the step reports it;
- `status`, `failed` for the steps an error passed through.

A failed run keeps its steps up to the failure. Storing the timings never
fails a run. The run log line also ends with the phase times, for example
`took 412.3 s: setup 0.1 s, job 408.9 s, finish 0.0 s, marts 2.1 s,
checks 1.2 s`.

The dashboard's **Steps** tab (Pipeline) shows the latest run of each
job split into working and waiting time per step, run time by phase over the
last 14 days, and every step of the latest run.

Optimisations made from these timings, with their before and after numbers,
are logged in [`optimizations.md`](optimizations.md).

## Mart tests

The Phase 16 mart tests (key uniqueness, non-null keys, non-empty, value
ranges; see [`marts.md`](marts.md)) are stored here too, with the same
`run_id`.
