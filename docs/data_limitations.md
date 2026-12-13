# Stale-data incident and data limitations

## Stale-data incident: September 2026

The original pipeline treated every successful SteamSpy response as a fresh
measurement. That was incorrect. Both SteamSpy's bulk and per-app endpoints
returned unchanged values across repeated collections, while the database gave
each response a new `snapshot_time`. The timestamp represented collection time,
not the time SteamSpy measured the underlying value. As a result, the dashboard
plotted flat series that looked current even though the source values were
stale. For example, 7 Days to Die repeatedly displayed SteamSpy `ccu` of
`17,045` while Valve reported roughly `29,000` current players during diagnosis.

The first correction added authoritative Valve measurements for three test
games, but the dashboard still exposed the legacy SteamSpy chart for every
catalog game. Games outside that initial set therefore continued to show the
same misleading flat series. The completed correction:

- collects Valve's top-100 concurrent-player feed once per run;
- uses direct Valve player lookups for configured games outside that feed;
- records Valve's source timestamp when the feed supplies one;
- keeps collection time separate and uses it only as an explicit fallback;
- charts only Valve measurements while retaining SteamSpy snapshots for audit;
- excludes stale SteamSpy player, review, and price fields from regular
  dashboard analyses and the in-dashboard SQL Explorer;
- avoids fabricating or backfilling historical Valve values.

**Follow-up, October 2026: SteamSpy is frozen.** Daily snapshots since
1 September 2026 showed that SteamSpy no longer updates at all. Owner
estimates, review counts, two-week playtime and `ccu` were 100% unchanged on
every catalog run. The 1,000 games stayed the same, with not one added, and
names predate 2023 (Counter-Strike 2 is still "Counter-Strike: Global
Offensive"). The per-game `appdetails` endpoint returns the same values as
the page. Only SteamSpy's prices move, and the pipeline takes prices from the
Store. Since v1.2.0 the pipeline treats SteamSpy as a frozen reference:
- the dashboard labels SteamSpy figures while the staleness check sees them
  frozen;
- tags are fetched only when missing or older than `TAG_REFRESH_DAYS`;
- the staleness check reports the freeze, and when SteamSpy changes again,
  instead of failing every catalog run.
- since v1.5.1 a size check (`steamspy_snapshot_size`) warns when the
  weekly SteamSpy download shrinks; it fell from about 3,400 games to 2,260
  in late 2026.

Since v1.2.0 SteamSpy no longer decides which games exist
([ADR 5](adr/0005-replace-steamspy-as-catalog-source.md)):
- every game that appears in Valve's top-100 or most-played charts joins the
  catalog and is measured;
- names and companies come from the Store;
- review scores come from Steam review summaries on a daily rotation;
- the SteamSpy page is fetched weekly as a check for whether it has come
  back.

Duplicate observations had two scheduling causes. The scheduler originally ran
on container startup, and its single long sleep could wake fractionally before
the intended deadline and run twice. A separate user-level systemd timer was
also invoking the manual pipeline alongside the Compose scheduler. Startup
collection is now disabled, the scheduler rechecks its deadline after waking,
and the duplicate local systemd timer was disabled. Persistent deployments
should run exactly one scheduling mechanism.

## Data limitations

SteamSpy remains useful for catalog metadata and broad comparisons, but its
values are not treated as authoritative time-series measurements.

Important limitations:

- `owners` is an estimated range.
- The midpoint is useful for comparisons but is not an exact count.
- Owned copies are not equivalent to sales.
- SteamSpy does not provide source measurement timestamps. `snapshot_time` is
  only when this pipeline collected the response, and a successful response
  does not establish freshness.
- Valve's current-player endpoint may be cached upstream for a short interval.
- Valve supplies `source_measured_at` for its top-100 player feed. Direct player
  and review-summary calls do not include a source timestamp, so charts fall
  back to the explicitly labeled `collected_at` value for those observations,
  and to the run's finish time for runs that did not measure the game.
- Steam review totals use `language=all`, `purchase_type=all`, and
  `filter_offtopic_activity=0`. Moderation or classification changes can make
  totals decrease as well as increase.
- Recently released and low-ownership games may have unreliable estimates.
- `request=all` returns 1,000 games per page and is rate-limited.

The Game detail page warns when the latest three hourly player counts or daily
review totals of a game are identical, and the pipeline-health checks track
how many SteamSpy values stay unchanged between catalog runs. Legacy SteamSpy snapshots remain queryable for audit purposes but
are no longer charted because their collection timestamps do not establish
freshness.

Run exactly one scheduler. The Compose `scheduler` is the supported default;
disable any older cron or systemd timer that also invokes the manual `pipeline`
service.

These limitations should be considered when interpreting charts and derived metrics.
