# Steam Data Pipeline

A data pipeline for Steam games that runs around the clock on a home TrueNAS
server. Every hour it collects Valve player counts, Steam Store details and
prices, review summaries and update news for about 10,000 games. It stores
every API response untouched, loads normalized tables with history, rebuilds
analytics marts, checks its own data, and shows it all in a Streamlit
dashboard.

It is a data-engineering portfolio project built around one principle that
came out of a [real incident](docs/data_limitations.md): every number shown
says where it comes from and what its timestamp means.

![Dashboard overview](docs/screenshots/overview.jpg)

**Version:** see the [latest release](https://github.com/infish/steam-data-pipeline/releases/latest) and [`CHANGELOG.md`](CHANGELOG.md).

## Architecture

```mermaid
flowchart LR
    subgraph sources["API sources"]
        spy["SteamSpy<br>catalog, tags"]
        valve["Valve Web API<br>players, leaderboard,<br>review summaries, news"]
        store["Steam Store<br>details, prices, reviews"]
    end

    subgraph jobs["Jobs (in-process scheduler)"]
        players["players_hourly<br>every hour at :07"]
        counts["player_counts_hourly<br>every hour at :10"]
        refresh["refresh_hourly<br>every hour at :37"]
        catalog["catalog_daily<br>20:00"]
        reviews["reviews_daily<br>20:30"]
    end

    raw[("Raw landing<br>raw_api_responses")]
    normalized[("Normalized<br>games, observations, dimensions,<br>price history, review history, events")]
    marts[("Marts<br>rebuilt after every job")]
    quality[("data_quality_results")]
    dashboard["Streamlit dashboard"]

    sources --> jobs
    jobs --> raw
    raw --> normalized
    normalized --> marts
    normalized --> quality
    marts --> quality
    marts --> dashboard
    quality --> dashboard
```

Every response is stored in the raw layer before parsing. Three sources are
trimmed first: review answers keep only the totals, news answers lose the
article text and author, and Steam's front page keeps only the part with the
event. The jobs parse the stored copy into normalized tables, SQL transforms
rebuild the marts after every job, and data-quality checks run on the result.
It all runs as one Docker Compose app: MySQL, Flyway migrations, the scheduler
and the dashboard.

| Job | When | What it does |
| --- | --- | --- |
| `players_hourly` | every hour at :07 | Valve's top-100 chart and daily-peak leaderboard, direct lookups for tracked games; charted games join the catalog |
| `player_counts_hourly` | every hour at :10 | direct player counts, one game at a time: 500 games every hour (450 regulars and 50 that change daily), every other game once a day at its own fixed hour |
| `refresh_hourly` | every hour at :37 | Store details, tags and review summaries for a slice of the catalog, sized by a time budget per API (`REFRESH_BUDGET_MINUTES`), so every game is refreshed every 7 days and gets a daily review count |
| `catalog_daily` | 20:00 Prague | prices for every catalog game (price history), weekly SteamSpy catalog check |
| `reviews_daily` | 20:30 Prague | review history and news for tracked games |

Details: [jobs](docs/jobs.md), [request budget](docs/request_budget.md),
[data lineage](docs/lineage.md).

## What this project demonstrates

- **Data contracts**: every source documented with fields, timestamp meaning,
  freshness, rate limits and caveats, plus recorded responses —
  [`docs/sources.md`](docs/sources.md),
  [`tests/fixtures/sources/`](tests/fixtures/sources/).
- **Raw landing layer**: responses stored before parsing, hash
  deduplication, retention, and reprocessing of any run —
  [`src/ingest/raw_store.py`](src/ingest/raw_store.py),
  [`src/reprocess.py`](src/reprocess.py),
  [ADR 2](docs/adr/0002-raw-landing-layer-with-hash-dedup.md).
- **Layered model**: raw → normalized → marts, versioned with Flyway —
  [`db/migrations/`](db/migrations/), [`db/transforms/`](db/transforms/),
  [`docs/data_dictionary.md`](docs/data_dictionary.md),
  [`docs/lineage.md`](docs/lineage.md).
- **Incremental, idempotent loads**: daily rollups rebuilt for touched days,
  keyed upserts that never let older data overwrite newer, per-run reprocessing
  that reproduces identical rows —
  [`src/jobs/players.py`](src/jobs/players.py),
  [`src/jobs/review_history.py`](src/jobs/review_history.py),
  [`tests/integration/test_raw_layer.py`](tests/integration/test_raw_layer.py).
- **Backfills**: years of source-dated review history and news on demand —
  [`src/backfill.py`](src/backfill.py).
- **History tracking (SCD Type 2)**: price versions with validity ranges —
  [`db/migrations/V8__price_history.sql`](db/migrations/V8__price_history.sql),
  [`src/jobs/prices.py`](src/jobs/prices.py),
  [ADR 3](docs/adr/0003-price-history-as-scd2.md).
- **Normalization of messy inputs**: company strings with commas inside
  names, HTML language lists, free-text release dates —
  [`src/parsing/`](src/parsing/), [`tests/test_parsing.py`](tests/test_parsing.py).
- **Request budgets**: rate limits planned per job and enforced by pacing
  each API's requests — [`docs/request_budget.md`](docs/request_budget.md).
- **Measured optimisation**: every run times its steps, and each change made
  from those timings is recorded with before and after numbers —
  [`docs/optimizations.md`](docs/optimizations.md).
- **Scale**: a catalog of about 10,000 games with a daily review series for
  every game, refreshed in hourly slices that each API's time budget sizes
  on its own, and a synthetic scale test showing under 1% of each run is the
  pipeline's own work — [`docs/scale.md`](docs/scale.md),
  [ADR 6](docs/adr/0006-5000-game-catalog-with-hourly-refresh.md),
  [ADR 7](docs/adr/0007-time-budgeted-refresh-per-api.md).
- **Fair sampling**: which games are counted every hour is decided only by
  each game's count at its own fixed hour, so being asked more often cannot
  improve a rank — [`src/jobs/player_roster.py`](src/jobs/player_roster.py),
  [ADR 8](docs/adr/0008-direct-player-counts.md).
- **Data observability**: freshness, volume, player coverage, staleness, duplicate rates,
  schema drift, refresh cycle, table invariants and mart tests stored after
  every run —
  [`src/quality/checks.py`](src/quality/checks.py),
  [`docs/observability.md`](docs/observability.md).
- **Orchestration**: per-job schedules, locks, run audit, abandoned-run
  reaping, DST-safe waits — [`src/scheduler.py`](src/scheduler.py),
  [`src/jobs/base.py`](src/jobs/base.py),
  [ADR 1](docs/adr/0001-mysql-and-in-process-scheduling.md).
- **Analytics engineering**: rolling windows, volatility, sentiment drift,
  event impact, Prague time without time-zone tables —
  [`db/transforms/`](db/transforms/), [`docs/marts.md`](docs/marts.md).
- **Honest data**: a documented stale-data incident and the design changes
  that followed —
  [stale-data incident](docs/data_limitations.md),
  [ADR 4](docs/adr/0004-steamspy-for-catalog-not-time-series.md).
- **Testing**: unit tests, integration tests against a real migrated MySQL,
  and replay of recorded API responses through the whole path —
  [`tests/`](tests/), [`.github/workflows/tests.yml`](.github/workflows/tests.yml).
- **Delivery and operations**: tests gate image publishing, release tags pin
  the TrueNAS deployment, least-privilege database accounts, a generated data
  dictionary checked in CI —
  [`.github/workflows/`](.github/workflows/),
  [`docker-compose.yml`](docker-compose.yml),
  [`scripts/generate_data_dictionary.py`](scripts/generate_data_dictionary.py).

## Dashboard

A Streamlit multipage app. Every chart has a caption saying where its numbers
come from and what its timestamp means, the main charts have a "Show exact
values" table with the numbers behind them, and the pages show live job
progress.

| Page | Shows |
| --- | --- |
| Overview | a banner naming anything overdue, when players were last measured, players right now, catalog size and Store-details coverage, most played, biggest weekly moves among games with at least 2,000 players; click a game to open its details |
| Game detail | when players and reviews were last measured, Store attributes and tags, daily and hourly players with patch markers (averages only for fully measured days; one line for games counted once a day), review sentiment, price history |
| Market explorer | genre and tag summaries, release years, free versus paid |
| Trends | Steam activity by hour and weekday, top-100 climbers and fallers, sales and the deepest discounts at the last price check, review mood, players after an update |
| Pipeline | a "Needs attention" list in plain words, job health, run durations and steps, source freshness, failing checks, request budget |
| Explorer | tables, views and marts with their columns, plus example queries |

Screenshots from the live deployment:
[game detail](docs/screenshots/game-detail.jpg),
[market explorer](docs/screenshots/market-explorer.jpg),
[trends](docs/screenshots/trends.jpg),
[pipeline](docs/screenshots/pipeline-health.jpg),
[explorer](docs/screenshots/sql-explorer.jpg).
More in [`docs/dashboard.md`](docs/dashboard.md).

## Quick start

You need Git and Docker with Docker Compose. No local Python or MySQL is
required.

```bash
git clone https://github.com/infish/steam-data-pipeline.git
cd steam-data-pipeline
cp .env.example .env    # then set the four passwords, e.g. openssl rand -hex 24
docker compose up --build -d
```

Open [http://localhost:8501](http://localhost:8501). To try the dashboard
without calling any API, seed the empty database from recorded responses:

```bash
docker compose run --rm pipeline python src/reprocess.py --seed-fixtures
```

Configuration, manual runs, backfills, tests and security are in
[`docs/operations.md`](docs/operations.md). Releases and the TrueNAS setup
are in [`docs/deployment.md`](docs/deployment.md).

## Data and artwork credits

- **Data:** the [Steam Web API](https://steamcommunity.com/dev) and
  [Steam Store](https://store.steampowered.com/) by Valve, and
  [SteamSpy](https://steamspy.com/). [`docs/sources.md`](docs/sources.md)
  lists every endpoint.
- **Artwork:** the game and event pictures on the dashboard and in its
  screenshots come from Steam and are © Valve and the games' developers and
  publishers.

This project is not affiliated with or endorsed by Valve. Steam and the Steam
logo are trademarks of Valve Corporation.

## Documentation

| Topic | Document |
| --- | --- |
| Run, configure, test, secure | [`docs/operations.md`](docs/operations.md) |
| Releases and TrueNAS deployment | [`docs/deployment.md`](docs/deployment.md) |
| Jobs and schedules | [`docs/jobs.md`](docs/jobs.md) |
| Dashboard pages and behaviour | [`docs/dashboard.md`](docs/dashboard.md) |
| Data model (tables, history, raw layer) | [`docs/data_model.md`](docs/data_model.md) |
| Every column | [`docs/data_dictionary.md`](docs/data_dictionary.md) (generated) |
| How tables feed each other | [`docs/lineage.md`](docs/lineage.md) |
| Analytics marts | [`docs/marts.md`](docs/marts.md) |
| Data-quality checks | [`docs/observability.md`](docs/observability.md) |
| API sources and their caveats | [`docs/sources.md`](docs/sources.md) |
| Request budget per API | [`docs/request_budget.md`](docs/request_budget.md) |
| Measured optimisations | [`docs/optimizations.md`](docs/optimizations.md) |
| Scale tests | [`docs/scale.md`](docs/scale.md) |
| Stale-data incident and data limitations | [`docs/data_limitations.md`](docs/data_limitations.md) |
| Design decisions | [`docs/adr/`](docs/adr/) |

## Technology

Python 3.12, Pandas, Requests, MySQL 8.0, Flyway, Streamlit, Plotly, Docker
Compose, `unittest`, GitHub Actions and GHCR.

```text
.
├── .github/workflows/        CI: unit + integration tests, gated image publishing
├── .streamlit/config.toml    dashboard theme
├── db/migrations/            Flyway: versioned V*__ schema changes, repeatable views
├── db/transforms/            SQL that rebuilds each analytics mart after every job
├── deploy/                   TrueNAS Custom App definition
├── docs/                     reference docs (see Documentation), ADRs,
│                             screenshots
├── src/
│   ├── api/                  HTTP calls to SteamSpy and Steam, via the raw layer
│   ├── ingest/               raw landing layer, fixture and raw replay sessions
│   ├── jobs/                 run lifecycle (lock, run row, raw store) and jobs
│   ├── marts/                mart build step and mart SQL tests
│   ├── parsing/              pure parsers for API payloads
│   ├── quality/              row-level validation
│   ├── transform/            SteamSpy row transformation
│   ├── database/             MySQL connection
│   ├── dashboard.py          Streamlit entry point and page navigation
│   ├── dashboard_pages/      the dashboard pages
│   ├── dashboard_common.py   shared queries, caching and formatting
│   ├── dashboard_data.py     pure chart shaping (gaps, price steps, budget)
│   ├── dashboard_style.py    palette, chart style, cards and status badges
│   ├── main.py               run the pipeline once
│   ├── reprocess.py          rebuild a run from its stored raw responses
│   ├── scheduler.py          in-process scheduler
│   └── config.py             environment configuration
├── scripts/                  data dictionary generator, scale test, player roster report
├── tests/
│   ├── fixtures/sources/     recorded API responses (see docs/sources.md)
│   ├── integration/          tests against a real MySQL (INTEGRATION_DB=1)
│   └── test_*.py             unit tests
├── .env.example
├── CHANGELOG.md
├── docker-compose.yml
├── Dockerfile
└── requirements.txt
```

