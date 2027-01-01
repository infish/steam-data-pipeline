# Changelog

This file records user-visible changes to the Steam data pipeline.

## Unreleased

### Changed

- Trends "Players in the week after an update" is now "Players after each
  update". Updates are grouped under their game, newest first, so several
  updates of one game no longer look like one game listed many times. Every
  update of the last 90 days with enough data is shown, not only the ten
  biggest changes, and each bar has its percentage next to it.
- In that chart a hollow bar marks an update that had another update of the
  same game within 7 days, because the change can't be tied to one of them.

## v1.8.0 — 2026-12-25

### Added

- A new job, `player_counts_hourly`, asks Valve for player counts one game at
  a time, so games outside the top 100 are counted too. It runs every hour at
  :10. 500 games are asked every hour, every other game in the catalog once a
  day at its own fixed hour.
- The 500 hourly games are chosen fairly, once per UTC day. Games are ranked
  only by the count at their own fixed hour, so being asked more often cannot
  improve a rank. 450 are regulars, which stay until another game scores at
  least 10% more, and 50 change every day to explore the rest of the catalog.
  Until enough of the catalog has been counted, the hourly games are those
  that were in the top 100 in the last week.
- `scripts/player_roster_report.py` reviews that choice: the effect of the 10%
  margin, what exploring found, how evenly the catalog is covered and what the
  requests cost.
- A run that could not count every game that was due says so in a warning, and
  the games it missed go first the next day.
- A daily check, `player_coverage`, shows whether enough games were counted
  the day before: a warning below 97%, a failure below 80%. The 500 most
  reviewed games are judged separately as well.
- The Request budget tab shows player counts on their own line.
- New settings: `PLAYER_COUNTS_HOURLY_GAMES` (default 500, 0 switches it off),
  `PLAYER_COUNTS_EXPLORE_GAMES` (default 50), `PLAYER_COUNTS_DAILY` (default
  true) and `JOB_PLAYER_COUNTS_MINUTE` (default 10).

### Changed

- The player summary tables rebuild only recent days after each job, so they
  stay fast as more games are counted. After the update, the first run
  rebuilds them once in full.
- The 7-day average and volatility use only days with counts in at least 20
  different hours. A partly measured day reads too high, so it no longer
  counts. A game without a full day in the last week has no 7-day average.
- Day and week changes compare a full day only with a full day. Changes that
  involve a partly measured day are now empty.
- Game detail hides the daily average on days with counts in fewer than 20
  hours and keeps the peak. A game counted once a day has one line with that
  count and no hourly chart. The weekly change names the day it belongs to.
- Hourly players have one point per hour, whichever job counted it.
- Game detail opens by itself only on games with hourly data, when there are
  any.
- "Biggest moves this week" uses the newest completed UTC day, because today
  is not a full day yet, and only games counted every hour.
- "Players in the week after an update" compares only days with counts in at
  least 20 hours. Older updates without such days on both sides have no value
  any more.
- A daily average uses one count per hour, the newest, so an hour that was
  counted twice weighs no more than the others.
- The usual peak hour uses the last 28 days instead of 90.
- The log of player-count requests is deleted after `RAW_RETENTION_DAYS` (30),
  because it would grow by about 7 million rows a year. The counts themselves
  are kept as before, and so is the log of every other request.

### Fixed

- Reprocessing an old run can no longer silently delete good data. If the
  rebuild would leave a game without the row it had, the command now stops
  with an error that names the games, and nothing changes.
- Reprocessing a run uses the tracked games that run asked for, not today's
  `STEAM_TRACKED_APPIDS`. Games added or removed since no longer cost it rows
  or add a false warning.
- A day on which Valve's top-100 list could not be read no longer looks as if
  every game left the top 100.

## v1.7.2 — 2026-12-23

### Added

- The sidebar links to the source code on GitHub, under the title.

### Changed

- The raw copies of Steam's answers no longer hold personal content. A review
  answer is saved with its totals only, without the one review and Steam ID
  that Steam adds, and a news answer is saved without the article text and
  author. Titles, dates and links stay. Copies saved before this version are
  deleted by the normal cleanup, within about 30 days.

### Fixed

- Game detail says "Free" only for games Steam says are free. A paid game
  without a price, for example one that is not released yet, now shows
  "No price".
- A broken answer from the Steam Store no longer marks a game as not on the
  Store. The game keeps its details, the run shows a warning, and the game is
  asked again on the next run. Only a clear "no" from the Store counts.

## v1.7.1 — 2026-12-23

### Added

- The dashboard credits its sources. The bottom of the sidebar names and links
  the Steam Web API, the Steam Store and SteamSpy, and says who owns the
  artwork and that the project is not affiliated with Valve. Game detail names
  the publisher of the game whose art it shows, and Overview credits the event
  art. The README has the same credits.

## v1.7.0 — 2026-12-23

### Added

- While a Steam event such as the Winter Sale runs, the dashboard wears it.
  Overview shows Steam's own art behind the header and a "Steam Winter Sale
  is on" label; the other pages get the art's colors, blurred, and phones get
  blurred art everywhere. Without an event the pages are deep blue, and Game
  detail keeps the game's own art. `players_hourly` checks Steam's front page
  once an hour (one more Store request) and keeps each event in the new table
  `store_events`, so an event appears and disappears within about an hour.
  Checked with the Winter Sale only: a smaller event that Steam presents
  differently leaves the pages blue.
- Every page except Game detail has a deep Steam-blue backdrop that fades
  into black. Like the art on Game detail, which stays as it was, it keeps
  still and fades out slowly as you scroll down. Charts, tiles, cards and
  alerts sit on nearly solid dark panels, so their colors read the same as
  before.

### Changed

- Charts are easier to read on a phone. Date labels are short and level
  ("14 Dec" instead of a slanted "Mon 14 Dec 00:00"), long lines no longer
  carry a dot on every point, large counts read "120k", and side titles
  that repeated the card's title are gone. A single measurement between
  two gaps keeps its dot. Trends "A typical week" uses its full width
  instead of a color scale; tap a square for the number.
- Dates are written one way everywhere: "14 Dec 2026" in texts and tables,
  with the weekday when you tap a chart. The Explorer page still shows
  dates as the database stores them.

### Fixed

- Long game names on Trends no longer run off the left edge of a phone, and
  names on Overview no longer shrink until they are hard to read. They are
  shortened with "…"; tap a bar for the full name on Trends.

## v1.6.5 — 2026-12-23

### Added

- Game detail shows the game's Steam art, dimmed, behind the page. The art
  stays still and fades out slowly as you scroll down. Charts, tiles and
  tables sit on nearly solid dark panels, so lines stay readable over art
  of the same color. Games without wide library art show Steam's own store
  page background instead. The images load from Steam's servers in the
  visitor's browser.

## v1.6.4 — 2026-12-23

### Changed

- Game detail opened from the menu now shows a random game with player
  data: counted on at least 7 of the last 14 days, and still counted today
  or yesterday. Before, it always opened the first name in the alphabet,
  often a game with no player chart. A game clicked on Overview or opened
  from a link still opens as chosen, and the dropdown still lists every
  game.

### Fixed

- Hover labels on charts with a plus or minus sign now round to one
  decimal place. Overview "Biggest moves this week", Trends "Biggest mood
  swings" and Trends "Players in the week after an update" showed every
  digit, like "-87.17439466856564 points"; they now show "-87.2 points".
  Plotly ignores a hover format that has both a sign and decimals, so
  these numbers are now formatted before they reach the chart, and a test
  stops that format from coming back.
- Market explorer's genre and tag charts show tidy hover lines:
  "average review score: 78.5%", "in the top 100: 3" and "tag votes:
  12,345", instead of raw column names and two decimals.

## v1.6.3 — 2026-12-20

### Changed

- Overview's game charts are easier to read and to click. Game names are
  larger and bright, in their own column left of thinner bars. A click on
  a game's name, its bar or anywhere on its row opens it on Game detail,
  and the pointer turns into a hand over the chart. Before, only the bar
  itself opened the game, and nothing showed that it could be clicked.
  Names longer than 24 characters are shortened with "…"; hovering shows
  the whole name.

## v1.6.2 — 2026-12-19

### Added

- Click a game on Overview to open it. A bar in "Most played right now" or
  "Biggest moves this week", or a row in their "Show exact values" tables,
  opens that game on Game detail in the same tab. A short note under each
  card says so.
- Game detail keeps the chosen game in the web address (for example
  `?appid=730`), so a game's page can be bookmarked or shared. An unknown id
  opens the first game, as before.
- Pipeline now says why a run failed. The "Needs attention" list names the
  step that failed and the start of the stored error, for example "Run 3311
  failed at `load_games`: 1406 (22001): Data too long for column
  'developer' at row 1428." Under "Every step of the latest run", a red box
  names the failed step and shows the full error text.

## v1.6.1 — 2026-12-19

### Fixed

- The daily catalog run no longer fails when SteamSpy lists a very long
  developer, publisher or genre text (run 3311 on 19 Dec 2026 stopped with
  "Data too long for column 'developer'" and saved no games). These columns
  now keep the whole text (migration V15), and a single company name longer
  than 255 characters is cut, as before, instead of failing the run.

## v1.6.0 — 2026-12-19

### Added

- Pipeline opens with a "Needs attention" list: failed or late jobs,
  overdue sources and failing checks, in plain words. When all is well it
  says "Nothing needs attention." The Freshness tab lists failing sources
  first and uses friendly source names (for example "Review summaries").
- Overview's warning banner now says what is wrong, for example "Review
  summaries overdue. Other data is fresh.", and links to Pipeline's
  "Needs attention" list. It stays hidden when nothing needs attention.
- Overview shows when players were last measured: "Latest player snapshot"
  under the title, and the run time on the "Most played right now" card.
- The "With Store details" figure on Overview shows its share of the
  catalog (for example "12.3% of the catalog").
- "Show exact values" under the main charts: a folded table with the
  numbers behind Overview's "Most played right now" and "Biggest moves
  this week", Game detail's "Daily players" (last 14 UTC days, a day
  without data shows "—") and Trends' "Share of games on sale per day"
  (last 14 UTC days). The charts stay as they were.
- Game detail says when the game's players and reviews were last
  measured, under its name.

### Changed

- Overview's "Biggest moves this week" only compares games that had a
  daily peak of at least 2,000 players a week earlier, so a tiny game going
  from 30 to 900 players no longer tops the chart. The caption says how
  many games were compared.
- Trends' "Deepest discounts now" is now "Deepest discounts at last price
  check", with a "Since" column: the day the daily price check first saw
  that price.

## v1.5.5 — 2026-12-19

### Fixed

- Game detail no longer crashes for a game with no reviews. The
  "Positive" card shows `—` when the newest review summary has no share,
  or when there are no review rows at all.
- Overview's "vs previous hour" players change now compares only the games
  that appear in both runs, and only when the runs are 30 to 90 minutes
  apart and both have the full chart (at least 50 games). When Valve's
  chart fails and a run holds only the tracked games, or hours were
  skipped, the card shows no change instead of a huge drop.
- Pipeline's "Jobs healthy" now counts out of all four scheduled jobs, and
  a late job (no run for 1.5 times its interval) no longer counts as
  healthy.
- Trends' sales cards are now labelled "at last close" and name the UTC
  day they show, since prices are checked once a day.
- Docs: the README links to the latest release instead of naming a
  version that goes stale, and `docs/jobs.md` says four jobs, not three.

## v1.5.4 — 2026-12-14

### Fixed

- The Store details catch-up from v1.5.3 stalled. It fetched the larger of
  the normal 59 a run and a 24th of the overdue games, so it faded out at
  about 1,400 overdue games and the `details_refresh_cycle` check would
  have stayed on warn for weeks. Each run now fetches the normal slice plus
  an eighth of the overdue games, still at most 281 (the 15-minute budget):
  today's 2,243 overdue games clear in about a day (ADR 7, correction).

## v1.5.3 — 2026-12-13

### Changed

- The hourly refresh catches up overdue Store details. When games' details
  are missing or older than `DETAILS_REFRESH_DAYS` (after an outage, or the
  11-day cycle before v1.5.1), each run fetches enough extra games to clear
  the backlog in about a day, then drops back to the normal pace. At
  3,487 overdue of 9,769 games that is 146 a run instead of 59, about 8
  minutes, inside the 15-minute budget. Store request pacing is unchanged.
  `STORE_DETAILS_PER_RUN` still turns it off (ADR 7, addendum).
- Releases publish themselves: merging a top `CHANGELOG.md` heading with a
  version (for example `## v1.5.3 — 2026-12-20`) into `main` runs the tests,
  tags the commit, creates the GitHub Release with that section as its notes
  and builds the image. See `docs/deployment.md`.

## v1.5.2 — 2026-12-13

### Fixed

- Game detail: the Top-100 rank chart's axis shows whole ranks only. A game
  ranked #1 every day used to print "0, 0, 0, 1" on the axis, and ranks 1
  and 2 printed "1, 1, 1, 2, 2, 2". The axis now runs from half a rank
  above the best rank to half a rank below the worst, #1 at the top.

### Documentation

- README shortened to a front page (about 240 lines, was 1,170): what the
  project is, architecture with all four jobs, quick start, and a table of
  every document. The reference material moved to `docs/operations.md`,
  `docs/deployment.md`, `docs/jobs.md`, `docs/dashboard.md`,
  `docs/data_model.md` and `docs/data_limitations.md`.
- Updated for v1.5.1 (per-API refresh budget, refresh cycle and SteamSpy
  size checks) and corrected wording that predated the Valve-chart catalog.
- New screenshots from the live deployment, including the Trends page.
- Removed the finished October fix plan, `PLAN.md`.

## v1.5.1 — 2026-12-13

At 9,769 catalog games the hourly refresh fell behind: one shared cap of
300 requests cut Store details to about 37 games a run, an 11-day cycle
instead of 7 (ADR 7).

**Upgrade:** remove `REFRESH_MAX_REQUESTS` from the TrueNAS YAML, in both
the scheduler and the pipeline service. Left in, it still works, but now
caps each API's slice on its own and can keep a cycle from catching up.

### Changed

- `refresh_hourly` gives Store details and review summaries each their own
  slice, worked out from a run-time budget (`REFRESH_BUDGET_MINUTES`,
  default 15, allowed 1 to 18) and that API's pace. Store details keep a
  7-day cycle up to about 47,000 games, daily reviews up to 18,000.
- `REFRESH_MAX_REQUESTS` is now optional and unset by default. When set,
  it caps each API separately (1 to 1000).

### Added

- A run warning when the planned slices can't keep a refresh cycle on
  target, with the projected days.
- **Refresh cycle** check (`details_refresh_cycle`): warns when more than
  1% of the catalog's Store details are older than `DETAILS_REFRESH_DAYS`,
  and fails past one and a half cycles. A single game whose request keeps
  failing doesn't trip it.
- **SteamSpy download size** check (`steamspy_snapshot_size`): warns when
  the weekly SteamSpy snapshot falls below 80% of the median of the
  previous four (it fell from about 3,400 games to 2,260 in late 2026).

## v1.5.0 — 2026-11-29

### Added

- **Trends**, a new dashboard page:
  - **Steam activity:** players in the top-100 games hour by hour over
    14 days, and a typical week as a weekday-by-hour heatmap (Prague time),
    with the week's busiest and quietest hour.
  - **When each game peaks:** games by the hour their daily peak usually
    falls in; Game detail also says when its game is usually busiest.
  - **Top 100:** the biggest climbers and fallers in Valve's daily-peak
    chart against a week earlier, newcomers, and how many games never left.
  - **Sales:** the share of catalog games on sale each day (US Store) and
    the deepest discounts now.
  - **Review mood:** games whose reviews of the last four weeks are kinder
    or harsher than their lifetime share.
  - **Updates:** average daily players in the week after a developer's
    patch notes against the week before (a correlation, labelled so).

### Changed

- Numbers count up more slowly towards the end (1.9 s, strong ease-out).
- The Request budget tab judges each API over its own period: SteamSpy's
  weekly pages over 7 days and its tag lookups over 30, so they no longer
  show 500% on page days.
- Each game's SteamSpy tag interval is 75-100% of `TAG_REFRESH_DAYS`, so the
  tags fetched in one week no longer all fall due in the same week.

### Fixed

- A SteamSpy page that fails (its server answered "Too many connections" on
  2026-11-28) gets one more try after the other pages, and a page with fewer
  than 1,000 games is a run warning. SteamSpy started updating again on
  2026-11-14 with short pages, which silently shrank the weekly snapshot
  from about 5,000 games to 3,500 (docs/sources.md).
- On phones whose browser forces its own font (seen on a Samsung phone with
  a custom font style), icons showed as their names ("warning",
  "keyboard_double_arrow_right") spilled over the text beside them. The
  dashboard now notices and shows a plain symbol, or nothing for decorative
  icons.
- Games the Store no longer sells, for which Steam has no review summary,
  were asked daily and each time left a warning on the run (and on the
  Overview page). They are now asked once a month, and an empty answer for
  them is logged instead of being a warning.
- Replaced a pandas timedelta spelling that warns of a future error.

## v1.4.2 — 2026-10-26

### Fixed

- A job slot that fell during a container restart (an app update) was
  skipped until the next one. On start, the scheduler now runs a slot missed
  in the last 15 minutes when that job has no successful run since.
- A job started while another job was loading its data waited 50 seconds
  for a database lock and failed. Tidying up abandoned runs now locks only
  those runs, and the mart rebuild no longer takes locks that block the
  other job's load.
- The sidebar run badges could lag minutes behind the dock: they now read
  the same 3-second check.
- On a phone, the job dock now sits at the top of the page and scrolls away
  with it, instead of staying fixed over the content.
- On a phone, a stray tap on a chart zoomed into it with no way back. Charts
  no longer zoom or pan; hover values still work.
- Replaced Streamlit's deprecated `use_container_width` with
  `width="stretch"`.

## v1.4.1 — 2026-10-25

### Changed

- The job dock shows only running jobs again (a bubble appears when a job
  starts and pops away after its finish), and hovering shows a card with
  the job's name, what it does, a progress bar, the time against its usual
  time and when it started, instead of a plain tooltip.

### Fixed

- The dock vanished when the sidebar was collapsed (phones, narrow
  windows): it was mounted in the sidebar, which then renders nothing. It is
  now mounted in the page.
- The tooltip flickered while hovered (it was rewritten on every frame).
- A run cut off by an app restart (still marked RUNNING) showed as running
  for ever: past its job's time limit plus 10 minutes it is now treated as
  interrupted (no bubble; "interrupted" in the sidebar).

## v1.4.0 — 2026-10-25

### Added

- **Motion on the dashboard**, from one small kit (`src/dashboard_motion.py`)
  where motion always means something (README, "Dashboard"):
  - A job dock at the top right of every page: one bubble per job, always
    shown. A running job's bubble fills with moving liquid and its glow
    breathes; at the end it ripples, shows a check (a cross if it failed)
    and drains back to idle. One small query every 3 seconds, shared by all
    visitors.
  - Sidebar dots that breathe while their job runs.
  - Liquid gauges for the Store-peak tile and each source's freshness.
  - Headline numbers that count up, chart bars that grow from their base,
    lines that draw from left to right and points that pop in.
  - Everything stays still for visitors who ask for reduced motion.

## v1.3.1 — 2026-10-24

Fixes from a review of v1.3.0, each checked against the code and fixed in
its own commit with a test that fails without it.

### Fixed

- **Reprocessing** a run in which a request succeeded on a retry dropped
  that request's data while reporting success: the replay used the stored
  retried attempt (a failed row) instead of the answer. Replays and the
  per-run game lists now skip retried-attempt rows. Do not reprocess runs
  from v1.3.0 with the old code; reprocessing them again with v1.3.1
  restores them while their raw payloads are kept (30 days).
- **`mart_review_trends`** gives a renamed game's older rows its current
  name, as a full rebuild would (the incremental build of v1.3.0 kept the
  old name in rows older than two days).
- **Request counts during an outage:** when every try of a request fails
  on a connection error or timeout, each attempt is recorded, not one.
- **reviews_daily's time limit** also stops its histogram and news
  requests.
- **The failure streak** counts a redirect or a non-JSON answer (a moved or
  switched-off API) as struggling.
- **Releases** publish one at a time, so two tags pushed close together
  cannot move `stable` backwards.
- **Dashboard:** when every database connection stays busy, visitors see
  "try again in a minute" instead of an error box.
- The worst case of one request is 135 s (v1.3.0 said about 90 s, leaving
  out the capped `Retry-After` waits), and one integration test no longer
  relies on a sleep.

## v1.3.0 — 2026-10-24

Fixes from an independent code review: all 13 findings were checked against
the code, confirmed and fixed, each in its own commit with a test that fails
without the fix. Adds migration V14 (indexes only).

### Fixed

- **Price history:** a price answer that leaves games out, or is not an
  object (the Store sometimes answers `null`), no longer marks those games
  "unavailable" and back the next day, which counted a sale twice. A
  missing game keeps its price with a warning; only `"success": false` is
  unavailable.
- **Store details:** a game the Store does not sell (delisted) no longer
  takes a Store-details slot every hour; it waits for its turn.
- **SteamSpy staleness check:** with weekly SteamSpy pages it never stored a
  result after 2026-10-17; it now compares the last two runs that loaded
  snapshots.
- **Review rotation:** a run that failed no longer holds its games back for
  a day; only attempts from successful runs count as a game's turn.
- **Reprocessing** an older refresh run no longer overwrites newer Store
  details, names and tags.
- **Review worker:** closes its HTTP session when its database connection
  fails; the stop logic and an error on the worker are now tested.

### Changed

- **Bounded failures:** a request is tried at most three times (20 s read
  timeout, waits of 5 s then 10 s, `Retry-After` capped at 30 s): about
  90 s worst case instead of 253 s. Retried attempts are recorded in the raw
  layer. Five struggling answers in a row stop a run's requests to that API.
  Each job has a time limit (refresh 20 min, catalog 25, reviews 15) after
  which it keeps what it has, so a slow API cannot hold up the hourly
  player counts (docs/request_budget.md, "When an API fails").
- **Scale:** V14 indexes the queries over ever-growing history (freshness,
  schema drift, the payload purge, the review rotation), and the purge only
  looks at bodies still stored. `mart_review_trends` is rebuilt
  incrementally (the last days plus the tracked apps); reprocessing rebuilds
  it in full.
- **Releases:** `stable` moves only for the highest plain `vX.Y.Z` tag, never
  for a pre-release or an older-line fix.
- **Public dashboard:** at most 10 database connections at once however many
  visitors; Explorer examples cached for a minute; bootstrap limits the
  dashboard account to 20 connections (applies when the TrueNAS YAML is next
  pasted).
- Docs that had drifted from the code (request budget, sources, README,
  marts).

## v1.2.4 — 2026-10-24

### Changed

- `refresh_hourly` fetches its review summaries on a second thread while
  the Store details and tags run, since the two now go to different servers
  with separate limits. Each keeps its own pacer, so neither sees a faster
  pace. Measured live on the same slice: 206.8 s to 143.7 s (−31%);
  docs/optimizations.md, entry 7, which also has the measured effect of
  quiet games (−41% to −53% review summaries a day).

### Fixed

- The volume check judges each finished day once instead of after every
  run, so one unusual day is one warning, not about 50. It no longer checks
  `raw_api_responses`, whose daily count follows the request schedule by
  design (quiet games, catch-up runs); the raw layer is checked per source
  by freshness, schema drift and the duplicate rate.
- A game whose review summary fails (Steam answers some removed games with
  an empty summary) waits for its next turn instead of heading the rotation
  and being asked, with a warning, every hour.
- Schema drift reads the newest run's answers (up to 20) and fails only when
  none is complete, so one odd answer no longer fails it; a format change
  hits every answer and still does.

## v1.2.3 — 2026-10-23

### Changed

- Releases also move a `stable` image tag, and the TrueNAS YAML follows it
  instead of a fixed version. After this one last YAML change, a new
  release shows up as an update in TrueNAS **Apps** and installs with one
  click. Pin a `vX.Y.Z` tag to hold or roll back a version. The code is the
  same as v1.2.2.

## v1.2.2 — 2026-10-23

### Fixed

- Review summaries come from the Web API's
  `IUserReviewsService/GetAppReviews` (no key). Valve switched off the
  Store's `appreviews` endpoint on 2026-10-22; it redirected to the Store
  home page, so from about 01:30 on 2026-10-23 every summary failed with a
  warning. Same totals (all purchases, all languages), same 1.2 s pacing,
  probed live up to 300 requests per 5 minutes. The rotation resumes with
  the games whose summary is oldest.
- A JSON API answer reached through a redirect is now recorded as a failed
  request instead of storing the page it redirected to as a success. The
  freshness check would have flagged the outage above within hours.
- The dashboard shows viewers a generic message instead of a Python
  traceback when something fails (`client.showErrorDetails = "none"`), so a
  public dashboard does not reveal file paths or the database user.
- Dashboard request budget: review summaries are counted against their own
  limit (tested at 300 per 5 minutes, paced at 250) instead of the Store's
  150, which marked the Store as over its limit after v1.2.1. The planned
  daily volumes now match the 5,000-game catalog (docs/request_budget.md):
  Store 770, reviews 5,040, SteamSpy 173 a day.

## v1.2.1 — 2026-10-20

### Changed

- Dashboard: the Operate pages are renamed **Pipeline** (was Pipeline
  health) and **Explorer** (was SQL explorer). Their URLs are unchanged.
- Store price checks ask for 200 games per request instead of 50, tested live
  up to 500. The daily price check for 5,040 games goes from 101 requests and
  211 s to 26 requests and 53 s (docs/optimizations.md, entry 3).
- Review summaries (`appreviews`) have their own pacer at 1.2 s instead of
  sharing the Store's 2.1 s; a live probe ran 300 per 5 minutes without a
  refusal. `refresh_hourly` goes from about 503 s to 313 s (entry 4).
- Quiet games get their review summary less often: a game whose last two
  summaries had the same review total waits `QUIET_REVIEWS_REFRESH_DAYS`
  (default 3) instead of `REVIEWS_REFRESH_DAYS` (1); a changed total makes
  it daily again. `0` turns this off (entry 5).

### Fixed

- The genre, tag and release-year marts looked up each game's latest review
  summary through a join that grew with the review history, so every run's
  mart rebuild got slower (49 s for the tag mart after 48 simulated hours at
  5,000 games). They now read it through the `(appid, collected_at)` index:
  0.11 s, identical results (entry 6).

## v1.2.0 — 2026-10-17

### Added

- A 5,000-game catalog (ADR 6): `STEAMSPY_PAGES` (default 5) SteamSpy pages
  of 1,000 games, one page a minute, weekly, plus Valve's chart games and
  tracked apps.
- `refresh_hourly` (every hour at `JOB_REFRESH_MINUTE`, default :37) does
  the Store work in hourly slices. Every game gets its Store details and
  tags every `DETAILS_REFRESH_DAYS` (7) and its Steam review summary every
  `REVIEWS_REFRESH_DAYS` (1): a daily review series for every game. Slice
  sizes follow the catalog size within `REFRESH_MAX_REQUESTS` (300) Store
  requests per run. `STORE_DETAILS_PER_RUN` and `REVIEW_SUMMARIES_PER_RUN`
  are now optional fixed overrides, empty by default.
- `scripts/scale_test.py` and `src/ingest/synthetic.py`: push a synthetic
  catalog through every job with the API pauses off; results for 5,000 and
  20,000 games in docs/scale.md.

- The game list no longer comes only from frozen SteamSpy (ADR 5,
  `V13__catalog_sources`):
  - `players_hourly` adds every game in Valve's top-100 chart and
    most-played leaderboard to `games` (`catalog_source = 'valve_chart'`) and
    measures it, instead of skipping games missing from SteamSpy's list
    (about 30 of the top 100 every hour). `CATALOG_FROM_VALVE_CHARTS`
    (default true) switches this.
  - Tracked apps always get a games row (`catalog_source = 'tracked'`).
  - Store details supply each game's name and developer and publisher links
    (`games.name_source`, `game_details.companies_from_store`); a later
    SteamSpy page never overwrites them. Counter-Strike 2 is no longer
    "Counter-Strike: Global Offensive".
  - Steam review summaries for the other catalog games, oldest first, paced
    with the Store limit (by `refresh_hourly`, see above).
- Data check `new_games_have_store_details`: warns when a game added from the
  charts or tracked still has no Store details after 3 days.
- Store details go first to games added from the charts or tracked, then to
  other games without details, then to games whose name is not from the
  Store yet.
- Games that SteamSpy does not know (released after it froze) get "no tags"
  instead of a run warning, and are asked again after `TAG_REFRESH_DAYS`.

- `TAG_REFRESH_DAYS` (default 30): SteamSpy tags are fetched only for
  refreshed games whose tags are missing or older than this; 0 restores
  fetching them with every Store refresh.
- Dashboard: a "Frozen source" notice next to SteamSpy figures (Market
  explorer, the Game detail tags) while the staleness check sees SteamSpy
  frozen. It goes away by itself once SteamSpy's values change again.
- ADR 5 (proposed): replacing SteamSpy as the source of the game list, with
  what changes, what is lost, the request budget and open questions.

### Changed

- Raising `STEAMSPY_PAGES` (or moving `STEAMSPY_PAGE`) makes the SteamSpy
  pages due at the next catalog run, instead of waiting for
  `STEAMSPY_PAGE_INTERVAL_DAYS`.
- `catalog_daily` keeps the game list and the prices for every game; Store
  details and tags moved to `refresh_hourly`. A failed SteamSpy page is now
  a run warning instead of a failed catalog run. `reviews_daily` covers the
  tracked games again; the other games' summaries come from
  `refresh_hourly`. Store details and review-summary checks run after
  `refresh_hourly`, with a one-hour freshness interval.

- The SteamSpy page is fetched every `STEAMSPY_PAGE_INTERVAL_DAYS` (default
  7; 1 = every catalog run). Prices run every day for the whole catalog. `latest_successful_run` is now the latest catalog run with
  SteamSpy snapshots, so `current_game_metrics` keeps working between
  fetches. SteamSpy's freshness interval follows the setting, and the daily
  snapshot volume check was removed.
- The genre, tag and release-year marts take their review score from Steam
  review summaries instead of SteamSpy's frozen counts. The dashboard calls
  it "Steam review score", and its catalog counts cover the whole game list,
  with how many came from Valve's charts.
- SteamSpy is treated as a frozen reference. Daily snapshots showed its
  owner ranges, review counts, playtimes and `ccu` unchanged on every run
  since at least 2026-09-01, with the same 1,000 games and names from before
  2023 (docs/sources.md). The `steamspy_unchanged_fields` check now warns
  with "frozen since at least <date>" instead of failing every catalog run,
  and notes when SteamSpy starts changing again.
- docs/optimizations.md entry 2: about 33 SteamSpy tag requests a day instead
  of 120.

### Fixed

- The run-duration chart showed `daily_legacy` runs in the same orange as
  `catalog_daily`; older job names are now grey.

## v1.1.0 — 2026-10-14

### Added

- Run step timing (`V12__run_steps`): every run stores how long each step
  took in `run_steps`. Steps are the run's phases, the job's own steps, each
  mart and each check group. Per step it records the duration, the time
  spent waiting between API requests on purpose, the API requests made and
  rows written. A failed run keeps its steps up to the failure. The run log
  line ends with the phase times. See docs/observability.md.
- Dashboard: a **Steps** tab on Pipeline health shows where the latest run
  of each job spent its time (working versus waiting for rate limits), run
  time by phase over 14 days, and every step of the latest run.
- README: running the local stack without the scheduler
  (`docker-compose.override.yml`) when another deployment collects.

- TrueNAS shows a **Web UI** button for the dashboard (`x-portals` in
  `deploy/truenas-compose.yml`) on new installs; TrueNAS ignores it when
  added to an existing app.

### Changed

- Rate-limited requests are paced per API instead of preceded by a fixed
  pause: a request waits only until the API's interval (2.1 s Store, 1.1 s
  SteamSpy) has passed since the previous request to that API started. The
  limits are as strict as before. Measured on the live APIs,
  `catalog_daily` went from 468.7 s to 292.8 s (−37%) with the same 261
  requests; see docs/optimizations.md, a new log of optimisations and how
  each was measured.
- Data checks run after the job that produces their data, and only that
  job's runs get their failures as warnings. Before, every check ran after
  every job, so one stale catalog showed up as warnings on every hourly
  players run and as dozens of failed checks a day. Freshness still runs
  after every job as a watchdog, but a stale source of another job is only
  stored, not added to the run's warnings.
- The dashboard counts a data check as failing when its latest result is
  `fail` ("Checks failing" on Pipeline health and in the sidebar), instead of
  counting stored failures. The Data quality tab lists each check that is
  not passing now, with how often it had that status in the last 7 days.
- The sidebar status badges and "Jobs healthy" cover the current jobs only;
  `daily_legacy`, the name of runs from before the job split, stays in the
  run history.
- README upgrade steps: keep existing user and database names (older
  deployments use `steam_pipeline` as the schema owner), keep a rollback copy
  of the old YAML, and where to find the bootstrap and migrate logs.

## v1.0.1 — 2026-10-13

### Fixed

- `catalog_daily` no longer fails with MySQL error 1869 ("Auto-increment
  value in UPDATE conflicts with internally generated values") when one run
  contains company, tag or language names that MySQL's collation treats as
  equal, such as "Valve" and "VALVE". This stopped the first live catalog run
  before any rows were loaded, which also left the developer and publisher
  checks failing.

## v1.0.0 — 2026-10-13

### Added

- Raw landing layer (`V5__raw_api_responses`): every API request is recorded
  in `raw_api_responses` before parsing, with compressed body, SHA-256, HTTP
  status, parameters and fetch time; parsers read the stored copy. A body
  identical to the previous one for the same request is stored once and later
  rows point to it (`is_duplicate_of`).
- `RAW_RETENTION_DAYS` (default 30): payload bodies older than this are
  removed at the end of each daily run; metadata is kept.
- `python src/reprocess.py --run-id N` rebuilds a run's loaded rows from its
  stored raw responses, idempotently.
- Collection is split into three jobs with their own runs, locks and
  warnings: `players_hourly` (every hour), `catalog_daily` and
  `reviews_daily` (`V6__jobs_and_observations`, `pipeline_runs.job_name`).
- `player_observations` and `review_observations` store measurements by
  grain; the existing `steam_game_measurements` rows were copied into them and
  the old table is kept read-only.
- `player_daily` rolls hourly observations up per game and UTC day (peak,
  average, minimum, count, best rank); `most_played_daily` stores Valve's
  daily-peak leaderboard.
- `PLAYER_HOURLY_RETENTION_DAYS` (default 90) deletes old hourly observations;
  daily rollups are kept.
- `JOB_PLAYERS_MINUTE`, `JOB_CATALOG_TIME` and `JOB_REVIEWS_TIME` configure
  the schedule; `PIPELINE_RUN_HOUR/MINUTE` still set the catalog time if
  `JOB_CATALOG_TIME` is not given.
- `docs/request_budget.md` lists requests per job and source.
- Normalized dimensions (`V7__normalized_dimensions`): `companies` with
  `game_developers`/`game_publishers` parsed from SteamSpy strings (keeping
  names such as "Valve, Inc." whole); `game_details` from the Steam Store
  (type, release date, platforms, Metacritic, free-to-play, required age,
  recommendations); `genres`, `categories` and `languages` with their bridge
  tables; SteamSpy `tags` with vote counts.
- Each catalog run refreshes Store details and tags for the
  `STORE_DETAILS_PER_RUN` (default 120) stalest games, new games first, paced
  within the Store and SteamSpy rate limits. `STEAM_STORE_COUNTRY` (default
  `us`) sets the Store country.
- Price history (`V8__price_history`): each catalog run checks all catalog
  prices in batches of 50 and keeps Type 2 versions in `game_price_history`
  (`valid_from`, `valid_to`, `is_current`, `price_state` of `priced`,
  `no_price` or `unavailable`); unchanged prices write nothing. The
  `game_price_summary` view derives current price, on-sale flag, lowest price,
  discount events and days since the last discount.
- Review history and events (`V9__review_history_and_events`):
  `reviews_daily` upserts Steam's review histogram into `review_rollups`
  (monthly for each game's life, daily for 30 days, partial periods marked),
  stores a share-based reconciliation with the review summary in
  `review_reconciliation`, and adds new news items to `game_events` with
  `is_patch_notes` from Steam's `patchnotes` tag.
- `python src/backfill.py --source review_histogram|news --appids …` loads
  the same data on demand as a `backfill` job; repeated runs add no
  duplicates.
- Analytics marts (`V10__marts`, `db/transforms/`): player trends, typical
  peak hour (Prague time), review trends with sentiment drift, price status,
  genre/tag/release-year summaries, rough engagement and patch-release
  impact. They are rebuilt after every job, one transaction per mart, and
  tested in SQL (key uniqueness, non-null keys, row count, value ranges);
  failures become run warnings. `docs/marts.md` documents each mart.
- Data observability (`V11__data_quality_results`): after every job,
  freshness per source, daily volume against the 7-day median, unchanged
  SteamSpy fields between catalog runs, raw duplicate rates, schema drift
  against `docs/sources.md`, table invariants and the mart tests are stored
  in `data_quality_results`; failures become run warnings and never delete
  data. `docs/observability.md` documents the checks.
- Multipage dashboard: Overview, Game detail, Market explorer, Pipeline
  health and SQL explorer, every chart captioned with its source and
  timestamp meaning; screenshots in `docs/screenshots/`.
- Dashboard design: the sidebar groups pages into Explore and Operate and
  shows each job's latest-run status (ok, warnings, late, failed) and age;
  pages open with bordered headline numbers and split detail into tabs; a
  black and orange theme; all charts share one style and a
  colour-vision-safe palette
  (`src/dashboard_style.py`, theme in `.streamlit/config.toml`). Run warnings
  are one compact notice with the details in an expander.
- `python src/reprocess.py --seed-fixtures` seeds an empty database from the
  recorded API responses.
- `docs/data_dictionary.md`, generated from `information_schema` and
  `docs/data_dictionary.json` by `scripts/generate_data_dictionary.py`; CI
  fails when it is out of date or a table or view has no description.
- `docs/lineage.md` (sources → raw → normalized → marts) and decision records
  in `docs/adr/`.
- README: layered architecture diagram and a "What this project
  demonstrates" section linking each practice to its files.

### Fixed

- The Game detail page warns again when the latest three hourly player
  counts or daily review totals are identical; the warning had been lost in
  the dashboard redesign.
- `docker-compose.yml` passes `PIPELINE_RUN_HOUR`/`PIPELINE_RUN_MINUTE` from
  an older `.env` through to the catalog schedule when `JOB_CATALOG_TIME` is
  not set.

### Changed

- The run lifecycle moved from `main.py` to `src/jobs/base.py`.
  `python src/main.py` runs all jobs once, or only the jobs named on the
  command line.
- `latest_successful_run` and `current_game_metrics` now refer to the latest
  catalog run; `daily_pipeline_summary` is grouped by job.
- The dashboard reads players and reviews from the new tables and shows the
  latest run and any warnings of each job.
- Genres and languages now come from the Steam Store into `game_genres` and
  `game_languages`; the empty `games.genre` and `games.languages` columns
  (see the 2026-10-01 known issue) are left as they are.
- The writer account is also granted `DELETE`, which retention and
  reprocessing need. It still cannot create, drop or alter tables.
- Upserting a game never moves `first_seen_at` later or `last_seen_at`
  earlier, and older data never overwrites newer names or companies.
- Integration tests feed recorded HTTP payloads through the whole path
  (HTTP, raw layer, parsing, loading) instead of patching API functions.

## 2026-10-01

### Added

- Integration tests in `tests/integration/` that run the pipeline against a
  real, migrated MySQL database with canned API payloads, covering a
  successful load and the rollback of a run that fails after the snapshot
  insert. They run only with `INTEGRATION_DB=1` and a `_test` database.
- A CI `integration-tests` job with a MySQL 8.0 service container and Flyway
  migrations.
- Migration `V4__run_audit_columns` adds `measurements_loaded`,
  `rows_rejected` and `warning_message` to `pipeline_runs`, and backfills
  `measurements_loaded` for historical runs.
- A MySQL named lock (`steam_pipeline_run`) so a second concurrent run exits
  cleanly without creating a run row.
- Leftover `RUNNING` rows from interrupted runs are marked `FAILED` as
  abandoned at the start of the next run.
- The dashboard shows a warning, with the details in an expander, when the
  latest run completed with warnings.
- `docs/sources.md` documents every current and candidate data source (URL,
  fields, timestamp meaning, freshness, rate limit, caveats, accepted or
  rejected), with recorded responses in `tests/fixtures/sources/`. Confirmed:
  Store price batching works only with `filters=price_overview`; the review
  histogram returns monthly and daily buckets (no weekly) whose counts differ
  from review totals; news items carry a `patchnotes` tag.
- `PIPELINE_MAX_REJECTED_PERCENT` (default `5`) caps the share of SteamSpy
  rows that may fail validation before the run fails.
- Tracked games missing from the SteamSpy page are fetched with SteamSpy
  `request=appdetails` (at most one request per second), so they get a
  `games` row and snapshot and their Valve measurements are stored instead of
  discarded. A failed lookup is a run warning. `rows_extracted` can now exceed
  1,000.
- A separate writer account (`WRITER_DB_USER`, `WRITER_DB_PASSWORD`) with
  `SELECT, INSERT, UPDATE` on the database. The scheduler and manual pipeline
  now connect as the writer; the schema owner (`PIPELINE_DB_*`) is used only
  by Flyway. Existing deployments must add the writer variables before
  upgrading; see "Upgrading an existing TrueNAS deployment" in the README.

### Changed

- Valve enrichment failures no longer fail the run. A failed top-100 chart
  falls back to direct player lookups for tracked apps, a failed player lookup
  skips that app's measurement, and a failed or inconsistent review lookup
  keeps the row with empty review fields. Each case is recorded in
  `pipeline_runs.warning_message`. SteamSpy failures still fail the run.
- SteamSpy rows with row-level problems (missing name, missing or malformed
  owners, negative values, review score out of range, totals mismatch) are
  rejected individually instead of failing the run. The count is stored in
  `pipeline_runs.rows_rejected` and summarized in `warning_message`.
  `rows_extracted` now counts every row received and `rows_loaded` only the
  valid ones.
- Aligned both GitHub workflows on `actions/checkout@v7` and removed the
  leftover `refactor/production-ready` branch trigger from the test workflow.
- Corrected the README project tree.
- Top-100 games outside the catalog page are logged as a single INFO count
  instead of a per-run warning listing every app ID.
- The `Publish Docker image` workflow runs the full test workflow (now
  reusable via `workflow_call`) first and publishes only if it passes.
- Images get a `vX.Y.Z` tag when a `vX.Y.Z` git tag is pushed, in addition to
  the commit SHA tag; `latest` now moves only for builds from `main`.
- `deploy/truenas-compose.yml` pins the image to `v1.0.0` instead of
  `latest`. The README documents the release procedure.
- The dashboard caches query results for 5 minutes; "Run example" stays
  uncached. Queries are read through a database cursor, which removes the
  pandas "only supports SQLAlchemy" warning.

### Fixed

- The Valve measurement chart no longer draws a line across runs that did
  not measure the selected game; those runs now leave a gap. Points fall back
  from source time to collection time to run finish time.
- Games with the same name are now distinct in the dashboard's game selector,
  which uses the app ID and shows `name (appid)`.
- The "latest three values are identical" warning ignores runs without a
  measurement.
- `db-bootstrap` now runs `ALTER USER` after `CREATE USER IF NOT EXISTS`, so a
  rotated dashboard password takes effect instead of locking the dashboard
  out.
- The MySQL healthcheck and bootstrap pass the root password through
  `MYSQL_PWD` instead of `-p` on the command line.
- `db-bootstrap` fails with a clear error if a value it writes into SQL
  contains characters other than letters, digits, `_` and `-`.
- The `mysql` service no longer receives unused dashboard credentials, so
  rotating the dashboard password does not restart the database.
- A null or malformed SteamSpy `owners` value no longer crashes the
  transform with a `TypeError`; it becomes a rejected row.
- A failure while recording a failed run (for example, a failed rollback) no
  longer replaces the original pipeline error; it is logged and the original
  error is re-raised.
- The scheduler now waits for the configured run time in absolute time, so
  the daily run no longer fires an hour late after the spring DST change or an
  hour early after the autumn change.

### Known issues

- `games.genre` and `games.languages` have always been empty for games loaded
  from the SteamSpy catalog page, because `request=all` rows do not include
  those fields. Only games backfilled through `request=appdetails` have them.

### Removed

- Deleted the unused `db/init/01_create_dashboard_user.sh`; the dashboard
  account is created by the `db-bootstrap` service.

## 2026-09-16

### Fixed

- Replaced misleading SteamSpy `ccu` trend charts with current-player
  observations from Valve's top-100 concurrent-player feed.
- Added direct Valve player lookups for configured tracked games outside the
  top 100 and retained focused Steam review measurements.
- Recorded Valve's source measurement timestamp where available, separately
  from pipeline collection time.
- Removed legacy SteamSpy snapshots from dashboard charts. They remain stored
  and queryable for audit purposes without being presented as fresh data.
- Removed SteamSpy `ccu` fields from the dashboard's regular analysis tables
  and SQL examples; the raw historical column remains available for audit.
- Removed stale SteamSpy review and price summaries from regular dashboard
  analyses and limited the in-dashboard SQL Explorer to current operational,
  catalog, and Valve measurement objects.
- Expanded current-player coverage to catalog games present in Valve's top-100
  response; 7 Days to Die now uses Valve data rather than the frozen SteamSpy
  value.
- Disabled the duplicate user systemd timer so the Compose scheduler is the
  sole daily scheduler.

### Changed

- The dashboard's activity ranking and headline player count now use Valve
  measurements.
- Review metrics appear only for games with collected Steam review summaries.
- Added migration `V3__expand_valve_player_measurements.sql` to support player
  rank and player-only observations.
- Documented the stale-data incident, timestamp semantics, source coverage, and
  single-scheduler requirement.

## 2026-09-14

### Fixed

- Added initial Valve current-player and review measurements for Counter-Strike,
  Factorio, and Portal 2 after confirming SteamSpy's bulk and per-app values
  were stale.
- Labeled existing SteamSpy metrics and collection timestamps accurately.
- Disabled pipeline collection on scheduler startup and added deadline
  rechecking to prevent early-wakeup duplicate runs.
- Added freshness warnings for three identical consecutive Valve observations.

### Added

- Added migration `V2__steam_measurements.sql` and the
  `steam_game_measurements` table without deleting or rewriting historical
  snapshots.
