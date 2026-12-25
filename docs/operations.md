# Running the project locally

Set up, run, test and maintain the project with Docker Compose on one machine. For the TrueNAS deployment and releases, see [`deployment.md`](deployment.md).

## Prerequisites

Install:

- Git
- Docker
- Docker Compose

No local Python installation, MySQL server, or MySQL Workbench is required.

Verify:

```bash
git --version
docker --version
docker compose version
```

## Linux setup

Clone the repository:

```bash
git clone https://github.com/infish/steam-data-pipeline.git
cd steam-data-pipeline
```

Create the private configuration file:

```bash
cp .env.example .env
```

Generate four separate passwords:

```bash
openssl rand -hex 24
openssl rand -hex 24
openssl rand -hex 24
openssl rand -hex 24
```

Open `.env` and assign them to:

- `MYSQL_ROOT_PASSWORD`
- `PIPELINE_DB_PASSWORD` — schema owner, used only by Flyway migrations
- `WRITER_DB_PASSWORD` — used by the scheduler and manual pipeline runs
- `DASHBOARD_DB_PASSWORD` — read-only dashboard account

The bootstrap service writes the database name, the dashboard and writer user
names, and their passwords into SQL. It refuses to run unless each value
contains only letters, digits, `_` and `-`. Hex passwords from
`openssl rand -hex` always qualify.

Never commit `.env`. It is excluded by both Git and Docker.

Collection settings use these defaults:

| Variable | Default | Meaning |
| --- | --- | --- |
| `STEAMSPY_MODE` | `all` | SteamSpy catalog request |
| `STEAMSPY_PAGE` | `0` | SteamSpy catalog page |
| `STEAMSPY_PAGES` | `5` | SteamSpy catalog pages of 1,000 games, from `STEAMSPY_PAGE` on, one per minute |
| `STEAM_TRACKED_APPIDS` | `730,427520,620` | App IDs enriched with reviews and direct player fallback |
| `PIPELINE_MAX_REJECTED_PERCENT` | `5` | Fail the run if more than this % of SteamSpy rows fail validation |
| `RAW_RETENTION_DAYS` | `30` | Days to keep raw response bodies; metadata is kept forever, except for player-count requests, which are deleted completely |
| `DETAILS_REFRESH_DAYS` | `7` | `refresh_hourly` refreshes every catalog game's Store details within this many days (fractions allowed; 0 switches it off) |
| `REVIEWS_REFRESH_DAYS` | `1` | Same for Steam review summaries: `1` gives every game a daily review time series |
| `QUIET_REVIEWS_REFRESH_DAYS` | `3` | Games whose last two review summaries had the same total are refreshed this often instead; `0` treats every game as active |
| `REFRESH_BUDGET_MINUTES` | `15` | Minutes of requests each API (Store details, review summaries) may use per hourly refresh run, 1–18; the run warns when this makes a cycle slip past its target (ADR 7) |
| `REFRESH_MAX_REQUESTS` | empty | Optional cap on each API's requests per refresh run (1–1000), applied to details and reviews separately |
| `STORE_DETAILS_PER_RUN` | empty | Optional fixed number of Store details per refresh run instead of the derived one (0–300) |
| `TAG_REFRESH_DAYS` | `30` | Days before a refreshed game's SteamSpy tags are fetched again; 0 fetches them with every Store refresh |
| `CATALOG_FROM_VALVE_CHARTS` | `true` | Games that appear in Valve's top-100 or most-played charts join the catalog; `false` skips them as before v1.2.0 |
| `STEAMSPY_PAGE_INTERVAL_DAYS` | `7` | Days between SteamSpy catalog page fetches; 1 fetches it on every catalog run |
| `REVIEW_SUMMARIES_PER_RUN` | empty | Optional fixed number of review summaries per refresh run instead of the derived one (0–300) |
| `STEAM_STORE_COUNTRY` | `us` | Store country code; sets the price currency |
| `PLAYER_HOURLY_RETENTION_DAYS` | `90` | Days to keep hourly player observations; daily rollups are kept forever |
| `PLAYER_COUNTS_HOURLY_GAMES` | `500` | Games `player_counts_hourly` asks for every hour, 0–600; 0 switches the hourly part off. A lower number applies at once, a higher one from the next UTC day |
| `PLAYER_COUNTS_EXPLORE_GAMES` | `50` | How many of those hourly games change every UTC day, 0–600; more than the hourly number counts as all of them |
| `PLAYER_COUNTS_DAILY` | `true` | Whether `player_counts_hourly` asks for every other catalog game once a day, each at its own fixed UTC hour |
| `PIPELINE_TIMEZONE` | `Europe/Prague` | Timezone of the job schedule |
| `JOB_PLAYERS_MINUTE` | `7` | Minute past every hour for `players_hourly` |
| `JOB_PLAYER_COUNTS_MINUTE` | `10` | Minute past every hour for `player_counts_hourly`; keep it after `players_hourly`, whose games it skips |
| `JOB_REFRESH_MINUTE` | `37` | Minute past every hour for `refresh_hourly` (Store details, tags and review summaries in slices) |
| `JOB_CATALOG_TIME` | `20:00` | Local time for `catalog_daily` |
| `JOB_REVIEWS_TIME` | `20:30` | Local time for `reviews_daily` |
| `PIPELINE_RUN_ON_STARTUP` | `false` | Optional immediate collection on scheduler startup |

`PIPELINE_RUN_HOUR` and `PIPELINE_RUN_MINUTE` from earlier versions still set
the catalog time when `JOB_CATALOG_TIME` is not given, both in `.env` for
Docker Compose and directly in a TrueNAS YAML.

Keep `PIPELINE_RUN_ON_STARTUP=false` for persistent deployments. Container
restarts otherwise create extra observations unrelated to the daily schedule.

## Start the complete project

```bash
docker compose up --build -d
```

Check service states:

```bash
docker compose ps -a
```

Expected lifecycle:

- MySQL: running and healthy.
- Flyway: exited with code `0`.
- Scheduler: running and waiting for the configured daily time.
- Pipeline: absent unless a manual run was requested.
- Dashboard: running and healthy.

Open the dashboard:

[http://localhost:8501](http://localhost:8501)

The Compose port mapping publishes the dashboard on port `8501` on all host
interfaces. Restrict it with a firewall or change the mapping to
`127.0.0.1:8501:8501` if it should only be reachable locally.

## Run jobs manually

Run all five jobs once, in order (catalog, players, player counts, refresh,
reviews). The player counts alone take up to 20 minutes:

```bash
docker compose run --rm pipeline
```

Run only some jobs:

```bash
docker compose run --rm pipeline python src/main.py players_hourly
```

The scheduler does not collect on container startup, which avoids duplicate
observations during app restarts. It does catch up one missed slot: a job
whose scheduled time passed in the last 15 minutes with no successful run
since (the container was restarting during an update) runs right away.
Older slots are skipped, so a long outage never ends in a burst of runs. Manual runs remain available for focused
validation.

### Review the hourly player-count games

```bash
docker compose run --rm -e PYTHONPATH=src pipeline python scripts/player_roster_report.py --days 7
```

It only reads, and prints for the last completed UTC days whether extra
readings changed a rank, what the 10% margin did, what exploring found, how
evenly the catalog is covered and what the requests cost. How the games are
chosen is in [`jobs.md`](jobs.md).

### Local test stack

When another deployment (such as TrueNAS) does the scheduled collection, a
local stack can run without the scheduler, so both do not share the APIs'
rate limits. Create `docker-compose.override.yml` (gitignored), which Docker
Compose loads automatically:

```yaml
services:
  scheduler:
    profiles: ["collect"]
```

`docker compose up -d` then starts the database, migrations and dashboard
only; run jobs by hand as above. `docker compose --profile collect up -d`
starts the scheduler again.

## Backfill review history or news

Load review history or news for chosen games outside the schedule (the games
need a `games` row):

```bash
docker compose run --rm pipeline python src/backfill.py --source review_histogram --appids 730,620
```

```bash
docker compose run --rm pipeline python src/backfill.py --source news --appids 730 --count 100
```

Without `--appids`, the tracked games are used. The backfill runs as its own
`backfill` job with a run row, lock and raw responses. Running it again adds
nothing new: review periods and news items are keyed and upserted.

## Reprocess a run

Rebuild a run's loaded rows (snapshots, player or review observations,
depending on its job) from its stored raw responses, without calling any API:

```bash
docker compose --profile manual run --rm pipeline python src/reprocess.py --run-id 42
```

The run's responses are replayed through the same parsing and loading code
as the original run, in one transaction that first deletes the run's loaded
rows, so running it twice gives the same result. Only successful runs made
after the raw landing layer existed can be reprocessed, and only while their
payload bodies are within `RAW_RETENTION_DAYS`. The tracked games come from the
run's own requests, so later changes to `STEAM_TRACKED_APPIDS` do not matter;
other settings are today's. A request the original run did not make fails like
an unreachable API and becomes a warning.

If the rebuild would lose a game's row, for example because the pipeline no
longer uses the address the run asked, the command refuses: it names the
games, and the run's rows, counters and warnings stay as they were.

## View logs

```bash
docker compose logs pipeline
docker compose logs dashboard
docker compose logs mysql
```

Follow dashboard logs continuously:

```bash
docker compose logs -f dashboard
```

## Stop the project

```bash
docker compose down
```

The MySQL named volume remains intact.

To intentionally delete the development database and recreate it from scratch:

```bash
docker compose down -v
```

Warning: `-v` permanently deletes all snapshots stored in the Docker volume.

## Query MySQL without Workbench

Open the MySQL command-line client as the pipeline account:

```bash
docker compose exec mysql sh -c \
  'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u"$MYSQL_USER" "$MYSQL_DATABASE"'
```

Example SQL:

```sql
SELECT COUNT(*)
FROM current_game_metrics;

SELECT
    games.name,
    observations.collected_at,
    observations.source_measured_at,
    observations.current_players,
    observations.player_rank
FROM player_observations AS observations
JOIN games ON games.appid = observations.appid
ORDER BY observations.collected_at DESC
LIMIT 20;

SELECT name, observation_date, peak_players, avg_players_7d,
       peak_change_pct_wow
FROM mart_player_trends
ORDER BY observation_date DESC, peak_players DESC
LIMIT 20;
```

Exit the MySQL client with:

```text
exit
```

## Database migrations

Flyway reads SQL from:

```text
db/migrations/
```

Migration types:

- `V1__description.sql` — versioned migration, executed once.
- `V2__description.sql` — next schema change.
- `R__description.sql` — repeatable migration, rerun when its contents change.

Do not edit an already-applied versioned migration. Create the next numbered migration instead.

## Run automated tests

Tests run inside the application image and do not require local Python packages:

```bash
docker compose run --build --rm --no-deps \
  -e PYTHONPATH=/app/src \
  pipeline \
  python -m unittest discover -s tests -v
```

The API tests use mocks and never contact SteamSpy or Valve endpoints.

### Integration tests

Integration tests in `tests/integration/` run the pipeline against a real,
migrated MySQL database with canned API payloads. They are skipped unless
`INTEGRATION_DB=1` is set, and they refuse to run unless `MYSQL_DATABASE` ends
in `_test`, because every test deletes all pipeline rows.

Run them in a throwaway Compose project with its own database volume. The
tests clear tables between runs, which the pipeline's writer account cannot
do, so they connect as the schema owner. Load `.env` into the shell first;
`-e MYSQL_USER -e MYSQL_PASSWORD` then passes those values through without
putting the password on the command line:

```bash
set -a; . ./.env; set +a
MYSQL_USER="$PIPELINE_DB_USER" MYSQL_PASSWORD="$PIPELINE_DB_PASSWORD" \
MYSQL_DATABASE=steam_pipeline_test docker compose -p steam-test \
  --profile manual run --build --rm \
  -e INTEGRATION_DB=1 -e PYTHONPATH=/app/src \
  -e MYSQL_USER -e MYSQL_PASSWORD \
  pipeline \
  python -m unittest discover -s tests/integration -t tests -v
```

Remove the throwaway project afterwards:

```bash
docker compose -p steam-test --profile manual down -v
```

Never run integration tests against the `steam_pipeline` database used by a
real deployment. CI runs the same tests in the `integration-tests` job against
a MySQL service container migrated with Flyway.

## Security

- MySQL is not published to the host network.
- Database files live in a Docker named volume.
- Credentials are stored in an ignored `.env` file.
- The dashboard uses an account restricted to `SELECT` and `SHOW VIEW`.
- The scheduler and manual pipeline use a writer account restricted to
  `SELECT`, `INSERT`, `UPDATE` and `DELETE`; it cannot create, drop or alter
  tables. `DELETE` is needed for retention and reprocessing. The schema owner
  is used only by Flyway.
- `db-bootstrap` re-applies the dashboard and writer passwords on every start,
  so rotating a password in `.env` takes effect on the next
  `docker compose up -d`.
- The MySQL healthcheck and bootstrap pass the root password through the
  `MYSQL_PWD` environment variable rather than on a command line.
- Arbitrary SQL input is not accepted by the dashboard.
- Streamlit accepts connections on the container network; the host-side port
  mapping determines where the dashboard is exposed.
- Python services run as an unprivileged container user.

To make the dashboard public, put it behind a reverse proxy with TLS (with
WebSocket support, which Streamlit needs) rather than forwarding port 8501
directly, and never expose MySQL or the TrueNAS interface. The dashboard is
built to be public: it connects with a read-only account, runs no SQL a
visitor types (the Explorer offers fixed examples only), never renders
Steam's text as HTML, shows viewers no tracebacks
(`client.showErrorDetails = "none"`), and holds at most 10 database
connections at once however many people visit (the account is also limited
to 20 by `MAX_USER_CONNECTIONS`). Use an authenticated proxy or a private
network such as Tailscale for anything that should stay private.
