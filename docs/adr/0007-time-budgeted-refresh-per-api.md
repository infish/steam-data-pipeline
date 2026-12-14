# 7. A time budget per API for the hourly refresh

Status: accepted (2026-12-13), implemented in v1.5.1. Replaces the shared
`REFRESH_MAX_REQUESTS` ceiling of ADR 6.

## Context

ADR 6 sized each `refresh_hourly` slice from the catalog size, within one
ceiling, `REFRESH_MAX_REQUESTS` (300), shared by Store details and review
summaries. Above it, both slices shrank in proportion.

The two slices are not competing for anything. Since v1.2.4 they run on
separate threads, against separate APIs (the Store and the Web API's
`GetAppReviews`), each with its own pacer and its own rate limit. A shared
count only made sense when they ran one after the other.

The catalog has also grown well past ADR 6's 5,000 games, because SteamSpy
swaps hundreds of games in every week and old ones stay. At 9,769 games a
run wanted 59 details and 408 summaries, 467 requests. The ceiling cut that
to 300, and details fell to 37 a run: every game's Store details were
refreshed about every 11 days instead of every 7. Nothing in the run said
so.

## Decision

- **Each API gets its own ceiling**, worked out from a run-time budget,
  `REFRESH_BUDGET_MINUTES` (default 15, allowed 1 to 18, below the job's
  20-minute limit), and that API's pace:
  - Store details: 3.2 s per game (2.1 s Store pace, plus 1.1 s for a
    possible SteamSpy tag request on the same thread), so at most 281;
  - review summaries: 1.2 s per game, so at most 750.
- Store details keep their priority by construction: review summaries are
  on another thread and never take requests from them.
- **`REFRESH_MAX_REQUESTS` becomes optional**, unset by default. When set
  (1 to 1000) it caps each API's slice separately, so an old setup that
  still says `300` keeps working.
- The `STORE_DETAILS_PER_RUN` and `REVIEW_SUMMARIES_PER_RUN` overrides
  still replace the derived counts, and are still capped.
- **Every run warns when a ceiling makes a cycle slip** past
  `DETAILS_REFRESH_DAYS` or `REVIEWS_REFRESH_DAYS`, with the projected
  cycle, for example: "Store details refresh every 14.8 days, target 7:
  100,000 games need 596 a run, the run allows 281". A refresh switched off
  (0 days) never warns.

## Capacity at the default budget

| Refresh | Ceiling per run | Catalog that still meets the target |
| --- | ---: | --- |
| Store details, every 7 days | 281 | up to 47,208 games |
| Review summaries, daily | 750 | up to 18,000 games |

At 9,769 games a run asks for 59 details (about 3 minutes) and 408
summaries (about 8 minutes), so it stays well inside the budget.

## Consequences

- At today's catalog the details cycle is back to 7 days, and the review
  summaries stay daily.
- Runs take longer as the catalog grows, up to the budget, instead of
  quietly falling behind. Past the capacity above, the run says so.
- The review summaries' projected cycle is an upper bound: quiet games and
  tracked apps are asked less often by this job, so the real cycle is
  shorter.
- Upgrading: remove `REFRESH_MAX_REQUESTS` from the TrueNAS YAML, or it
  keeps capping each API.

## Addendum (v1.5.3): catching up overdue Store details

The normal details slice is exactly the pace that keeps the cycle, so it
has no headroom: once games fall behind (after an outage, or the 11-day
cycle before v1.5.1) they stay behind for a whole cycle. On 2026-12-13
3,487 of 9,769 games were older than 7 days and the `details_refresh_cycle`
check failed, with each run fetching 59.

Now each run counts the overdue games (no details, or details older than
`DETAILS_REFRESH_DAYS`) and fetches
`max(normal slice, ceil(overdue / 24))`, still capped by the time budget
and `REFRESH_MAX_REQUESTS`. A backlog is spread over about a day: 146 a run
for that backlog (about 8 minutes), shrinking every hour, and back to 59
once caught up. The run log says "Store details catching up: N overdue"
while it lasts.

- Store pacing is unchanged (one request per 2.1 s), so the Store limit
  of 150 per 5 minutes still holds (`docs/request_budget.md`); a run just
  takes longer. Review summaries, on their own thread, are not affected.
- `STORE_DETAILS_PER_RUN` still wins (no catch-up), and 0 days still means
  off.
- The projected cycle and its warning use the normal slice, so a
  temporary catch-up neither hides a real slip nor shortens the cycle
  shown.

### Correction (v1.5.4): add the catch-up to the normal slice

The normal slice only keeps pace with games turning overdue, so with
`max(normal, overdue / 24)` only the part above 59 shrank the backlog. The
extra fell as the backlog fell and stopped at 59 × 24 = 1,416 overdue games:
on 2026-12-14 the check had gone from fail to warn (2,243 overdue), but the
warning would have stayed for weeks.

Now a run fetches `normal slice + ceil(overdue / 8)`, with the same caps.
Every extra game shrinks the backlog, by an eighth a run: 2,243 overdue
games take 3 runs at the 281 ceiling, then fall below the check's 1% within
about a day, and reach zero. A small backlog still adds a few games
instead of none.
