# Dashboard

A Streamlit multipage app (`src/dashboard.py` and `src/dashboard_pages/`).
Every chart has a caption saying where its numbers come from and what its
timestamp means.

The sidebar groups the pages into **Explore** (Overview, Game detail, Market
explorer, Trends) and **Operate** (Pipeline, Explorer), and shows a status
badge for each job's latest run (ok, warnings, late, failed) with its age,
plus a link to Pipeline when data checks fail. The source code
on GitHub is linked under the title. Under the badges it credits the
sources of the data and artwork; Game detail names the publisher of the game
whose art it shows, and Overview credits the event art. Each page opens with
bordered headline numbers and then splits its detail into tabs. Charts share
one style (`src/dashboard_style.py`): a palette checked for colour-vision
deficiency, where a colour always means the same job or series, blue/red only
for rise/fall, and status always shown with an icon and a label. The theme
is black and orange, in `.streamlit/config.toml`; orange leads the chart
palette. Behind every page sits a still backdrop that fades out over the first
1,200 px of scrolling. While a Steam event runs (the Winter Sale, for example),
Overview shows Steam's art for it and names it under the title, and the other
pages get only the art's colors, blurred. On phones the art is blurred on
every page. Without an event the backdrop is deep Steam blue. Game detail
always shows the game's own art. The event comes from an hourly check of
Steam's front page (`store_events`); if that check fails, the last event stays
for up to 24 hours. The visitor's browser loads the picture from Steam (1.4 MB
for the Winter Sale, 0.25 MB on phones).
Charts, tiles, cards and alerts keep nearly solid dark panels over the
backdrop.

Motion comes from one small kit (`src/dashboard_motion.py`), and it always
means something:

- **Job dock:** while a job runs, a bubble in its colour sits at the top
  right of every page (also on phones, where the sidebar is collapsed; there
  it sits at the top of the page and scrolls away with it) and fills with gently moving liquid as the run progresses (time so far against
  the median of its last 10 runs; it holds just below full when a run takes
  longer than usual). When the run ends it fills, ripples, shows a check
  mark (a cross if it failed) and pops away; a run shorter than a check
  still shows its finish. Hovering shows a card with the job, what it does,
  its progress and when it started. The dashboard checks every 3 seconds
  with one small query shared by all visitors. A run still marked running
  after its job's time limit plus 10 minutes was cut off (for example by an
  app restart during an update): it gets no bubble, and the sidebar calls it
  interrupted until the job's next run tidies it up.
- **Charts** draw themselves when they appear: each bar grows from its base
  (left to right, bottom to top, or outward from zero for a negative value),
  lines draw from left to right and points pop in, while axes and labels are
  there at once. Charts are for reading: a tap, drag or scroll shows values
  but never zooms or pans, so a stray tap on a phone cannot trap the reader
  in a zoomed chart.
- **Charts on a phone:** the server doesn't know the screen's width, so every
  chart is drawn to fit a phone too: a few short, level date labels
  ("14 Dec"), "120k" instead of "120,000", names cut to 20 characters, and no
  dots on lines with more than 31 points, except on a point between two gaps.
  A tap shows the full date and number. Dates read "14 Dec 2026" everywhere
  except Explorer, which shows what the database stores.
- **Sidebar:** each job's dot breathes while it runs, and its badge reads the
  same 3-second check as the dock.
- **Gauges:** the Store-peak tile fills to the share of its limit used, and
  each source on the Freshness tab drains as its data ages and refills on
  every fetch.
- **Numbers** count up to their value when a page opens or a value changes,
  slowing down towards the end.

Everything stops for visitors whose system asks for reduced motion.

Streamlit draws its icons as words in an icon font. Some phone browsers force
their own font on every page (seen on a Samsung phone with a custom font
style), which shows the words instead, spilled over the labels. The
dashboard notices and shows a plain symbol (», ⚠, ✓) where an icon carries
meaning and nothing where it is decoration.

| Page | Shows |
| --- | --- |
| Overview | a banner naming what is overdue or needs attention (hidden when all is well), with a link to Pipeline; when players were last measured; players right now (Valve) with the change since the previous hour, games in the catalog, games with Store details and their share of the catalog, sources fresh; most played now; biggest week-over-week moves on the newest completed UTC day (only games counted every hour, with a daily peak of at least 2,000 players a week earlier); "Show exact values" tables under both charts; clicking a game's name, bar or table row opens it on Game detail; links to the other pages |
| Game detail | the chosen game is in the web address (`?appid=730`), so a game's page can be bookmarked or shared; opened without a game, it picks a random one with recent hourly player data; the game's Steam art behind the page, fading out as you scroll; when the game's players and reviews were last measured; Store attributes and SteamSpy tags; daily peak, average and 7-day average players, or one line for a game counted once a day (see below), with patch-notes markers and a "Show exact values" table (last 14 UTC days); top-100 rank; hourly players and the hour the game is usually busiest (hourly games only); review sentiment drift and monthly review history; price history as a step chart |
| Market explorer | genre and tag summaries, release-year groups, free versus paid |
| Trends | Steam activity (players in the top-100 games hour by hour, a typical week as a weekday-by-hour heatmap, the hour each game usually peaks); top-100 climbers, fallers and newcomers; the share of games on sale each day (with a "Show exact values" table) and the deepest discounts at the last price check, with the day each price was first seen; review mood (recent reviews against the lifetime share); players in the week after each update, grouped by game, with a hollow bar where another update of the game came within 7 days |
| Pipeline | a "Needs attention" list first (failed jobs with the failed step and error, late jobs, overdue or never-fetched sources, failing checks, run warnings; "Nothing needs attention." when all is well); jobs healthy, sources fresh, checks failing and the busiest Store window at a glance; tabs for run history and durations per job, where each job's latest run spent its time (steps, rate-limit waiting, requests) and run time by phase over 14 days, a red box under the steps naming the step that failed with the full error, freshness per source (failing first, friendly source names), checks not passing now, SteamSpy staleness and raw duplicate rates, request budget used versus planned |
| Explorer | tables, views and marts with their columns, and predefined example queries |

Screenshots from the live deployment:
[overview](screenshots/overview.jpg),
[game detail](screenshots/game-detail.jpg),
[market explorer](screenshots/market-explorer.jpg),
[trends](screenshots/trends.jpg),
[pipeline](screenshots/pipeline-health.jpg),
[explorer](screenshots/sql-explorer.jpg).

Behaviour shared by all pages:

- Query results are cached for 5 minutes, so a finished run can take up to
  5 minutes to appear. The Explorer's "Run example" button always queries
  the database directly.
- Series have one point per hour or day, and an hour or day without data
  leaves a gap instead of a line drawn across it. Two jobs count players, so
  an hour with two counts shows the newest.
- Valve player points use Valve's source time when available, otherwise the
  collection time.
- **Partly measured days are not shown as full ones.** A day's average, and
  its part in the 7-day average, needs counts in at least 20 different UTC
  hours; otherwise only the peak is shown. Today is never a full day until
  late in the UTC day, so changes against a week earlier use the newest day
  that has one and name it.
- **Games counted once a day** (at least 4 of the latest 7 days with data have
  only the count at the game's fixed hour) get one line, "Players", with that
  count. It shows the trend, not the peak. They have no hourly chart and no
  7-day average. A single day among the hourly games does not change this.
- Games are selected by app ID and shown as `name (appid)`, so two games with
  the same name stay distinct.

To try the dashboard without calling the APIs, seed an empty database from
the recorded responses in `tests/fixtures/sources/`:

```bash
docker compose run --rm pipeline python src/reprocess.py --seed-fixtures
```
