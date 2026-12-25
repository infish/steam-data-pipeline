# 8. Direct player counts for the whole catalog

Status: accepted (2026-12-25), implemented in the next release.

## Context

`players_hourly` reads Valve's top-100 list, plus the tracked games. Any
other game is counted only in the hours it is in the top 100. On the
dashboard that left gaps in most player charts, and averages that were too
high, because only a game's best hours were measured: Eternal Return had
between 0 and 9 measured hours a day from 12 to 24 December 2026. A missed
hour cannot be filled in later, because Valve only gives the current count.

Valve also answers for one game at a time
(`ISteamUserStats/GetNumberOfCurrentPlayers`, no key), inside or outside the
top 100. The catalog has about 9,800 games, so asking for all of them every
hour would take 235,000 requests a day.

## Decision

A new job, `player_counts_hourly`, asks for one game at a time:

- **500 games every hour**, for a full daily curve: peak, average and
  7-day average.
- **Every other catalog game once a day**, always in its own fixed UTC hour
  (`CRC32(appid) % 24`). One count a day shows the trend, not the peak. The
  fixed hour keeps days comparable and spreads the requests evenly.
- Games already counted in the current hour, by the top-100 list, are not
  asked again.

### How the hourly games are chosen

- **Only scheduled readings count.** A game's score is its highest count in
  its fixed hour over the last 7 complete UTC days. An hourly game gets 168
  chances a week to show a high number and a once-a-day game 7, so ranking by
  the highest count of any hour would keep games on the list because they are
  on it.
- **450 core games** stay until a challenger scores at least 10% more, so
  games near the cutoff do not swap places every day.
- **50 explorers** change every day, so a game whose fixed hour is a quiet one
  is still measured for a full day at some point.
- The list is fixed for the UTC day and saved in `player_hourly_roster`.
  Until one day has readings for 80% of the catalog, the hourly games are
  those that were in the top 100 in the last 7 days.

The split and the margin are starting assumptions, to be reviewed after 7
complete ranked days with `scripts/player_roster_report.py`.

### Pace and limits

Valve publishes no limit for requests without a key. The job uses the pace
that already works for review summaries on the same server, one request per
1.2 seconds, and stops a run after five refusals in a row. A run makes at
most 900 requests (18 minutes) and has a time limit of 20 minutes, so it ends
before `refresh_hourly` starts at :37. The 900 are games asked, not HTTP
attempts: a failed request is retried up to twice, at least 5 seconds apart,
so attempts never come faster than the pace, and in 20 minutes a run makes
about 1,000 of them at most. Every attempt is recorded and counted in the
request budget.

### Storage

The request log would grow by about 7 million rows a year. The daily cleanup
therefore deletes `valve_current_players` rows older than `RAW_RETENTION_DAYS`
(30) completely, instead of only their bodies. The counts themselves stay:
hourly rows for `PLAYER_HOURLY_RETENTION_DAYS` (90), daily summaries forever.
A row that a newer identical answer still points to is kept until that answer
is old enough too.

### Noticing missing counts

A run that was cut short says so in a warning, but the dashboard shows the
latest run, so the next good run hides it. The daily check `player_coverage`
([`observability.md`](../observability.md#player-coverage)) judges the
finished day as a whole.

## Capacity

A run has room for 900 games. With 500 hourly games that leaves 400 an hour
for the others: **9,600 once-a-day games** when no hourly game is in the top
100. Hourly games that the top-100 list already counted free their places, up
to 100 a run, so in practice there is room for about 11,000. The catalog needs
about 9,300. Beyond the capacity the run warns, and the games left out go
first the next day.

## Alternatives

- **Only the ~500 most played games.** Cheaper, but it leaves the rest of the
  catalog without data and gives no fair way to notice a game that is rising.
- **The Game Census's daily files**, for the old gaps or instead of asking.
  Not used: its counts are too sparse. For Eternal Return on 3 November 2026
  its daily peak was 4,221, ours 24,206.

## Consequences

- About 21,300 more requests a day, about 31,000 in all to Valve's Web API,
  against the 100,000 a day in its API terms.
- About 21,300 rows a day in the request log, level after 30 days at about
  640,000 rows and 440 MB.
- Old gaps stay.
- To undo: `PLAYER_COUNTS_HOURLY_GAMES=0` and `PLAYER_COUNTS_DAILY=false`. The
  job then asks for nothing and everything else works as before.
