"""players_hourly: Valve current players and the daily peak leaderboard."""

import logging
from datetime import timedelta

from api.steam_api import (
    ENRICHMENT_ERRORS,
    SOURCE_CURRENT_PLAYERS,
    get_most_played,
    get_player_measurements,
    get_store_event,
)
from config import (
    get_catalog_from_valve_charts,
    get_player_hourly_retention_days,
    get_tracked_appids,
)
from jobs.base import Job
from jobs.loading import apps_asked_in_run, ensure_games, known_appids


# The same event name seen again within this many days is the same event; the
# next Winter Sale is a new one.
SAME_EVENT_DAYS = 30


def load_player_observations(cursor, observations, run_id, collected_at):
    cursor.executemany(
        """
        INSERT INTO player_observations (
            run_id, appid, collected_at, source_measured_at,
            current_players, player_rank, source
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        """,
        [
            (
                run_id,
                row["appid"],
                collected_at,
                row["source_measured_at"],
                row["current_players"],
                row["player_rank"],
                row["source"],
            )
            for row in observations
        ]
    )
    return len(observations)


def rebuild_player_daily(cursor, run_id, updated_at):
    """Recompute player_daily for the (game, UTC day) pairs of this run.

    measured_hours counts the distinct UTC hours with a count, so two counts
    in one hour are one, and the average uses the newest count of each hour. scheduled_players is the latest count in the game's
    fixed hour, CRC32(appid) % 24, and NULL without one: no other hour
    replaces it. Migration V17 filled older days by the same rules.
    """
    cursor.execute(
        """
        INSERT INTO player_daily (
            appid, observation_date, peak_players, avg_players,
            min_players, observation_count, measured_hours,
            scheduled_players, best_rank, updated_at
        )
        SELECT * FROM (
            SELECT
                appid,
                observation_date,
                MAX(current_players) AS peak_players,
                AVG(IF(newest_in_hour = 1, current_players, NULL))
                    AS avg_players,
                MIN(current_players) AS min_players,
                COUNT(*) AS observation_count,
                COUNT(DISTINCT utc_hour) AS measured_hours,
                MAX(IF(
                    utc_hour = CRC32(appid) % 24 AND newest_in_hour = 1,
                    current_players, NULL
                )) AS scheduled_players,
                MIN(player_rank) AS best_rank,
                %s AS updated_at
            FROM (
                SELECT
                    obs.appid,
                    affected.day AS observation_date,
                    HOUR(COALESCE(obs.source_measured_at, obs.collected_at))
                        AS utc_hour,
                    obs.current_players,
                    obs.player_rank,
                    ROW_NUMBER() OVER (
                        PARTITION BY
                            obs.appid,
                            affected.day,
                            HOUR(COALESCE(
                                obs.source_measured_at, obs.collected_at
                            ))
                        ORDER BY
                            COALESCE(
                                obs.source_measured_at, obs.collected_at
                            ) DESC,
                            obs.run_id DESC
                    ) AS newest_in_hour
                FROM (
                    SELECT DISTINCT
                        appid,
                        DATE(COALESCE(source_measured_at, collected_at))
                            AS day
                    FROM player_observations
                    WHERE run_id = %s
                ) AS affected
                -- Counts are collected after they are measured, so earlier
                -- rows cannot belong to the day. This keeps the read to a few
                -- days per game (one day of slack for clock differences).
                JOIN player_observations AS obs
                    ON obs.appid = affected.appid
                   AND obs.collected_at >= affected.day - INTERVAL 1 DAY
                   AND DATE(COALESCE(
                           obs.source_measured_at, obs.collected_at
                       )) = affected.day
            ) AS measured
            GROUP BY appid, observation_date
        ) AS rollup
        ON DUPLICATE KEY UPDATE
            peak_players = rollup.peak_players,
            avg_players = rollup.avg_players,
            min_players = rollup.min_players,
            observation_count = rollup.observation_count,
            measured_hours = rollup.measured_hours,
            scheduled_players = rollup.scheduled_players,
            best_rank = rollup.best_rank,
            updated_at = rollup.updated_at
        """,
        (updated_at, run_id)
    )


def load_most_played(cursor, rollup_date, rows, run_id):
    cursor.executemany(
        """
        INSERT INTO most_played_daily (
            rollup_date, appid, player_rank, last_week_rank,
            peak_players, run_id
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        AS new
        ON DUPLICATE KEY UPDATE
            player_rank = new.player_rank,
            last_week_rank = new.last_week_rank,
            peak_players = new.peak_players,
            run_id = new.run_id
        """,
        [
            (
                rollup_date,
                row["appid"],
                row["player_rank"],
                row["last_week_rank"],
                row["peak_players"],
                run_id,
            )
            for row in rows
        ]
    )
    return len(rows)


def record_store_event(cursor, event, seen_at):
    """Store what the front page shows now: event, or None for no event.

    An event is one row for as long as it runs. The first check without it
    sets ended_at; if it comes back soon after (a page served without it for
    an hour), it goes on as the same event.
    """
    same_event_since = seen_at - timedelta(days=SAME_EVENT_DAYS)
    cursor.execute(
        """
        UPDATE store_events SET ended_at = %s
        WHERE ended_at IS NULL AND (name <> %s OR last_seen_at < %s)
        """,
        (seen_at, event["name"] if event else "", same_event_since)
    )

    if event is None:
        return 0

    cursor.execute(
        """
        SELECT event_id FROM store_events
        WHERE name = %s AND last_seen_at >= %s
        ORDER BY last_seen_at DESC
        LIMIT 1
        """,
        (event["name"], same_event_since)
    )
    rows = cursor.fetchall()

    if rows:
        cursor.execute(
            """
            UPDATE store_events
            SET art_url = %s, art_mobile_url = %s, last_seen_at = %s,
                ended_at = NULL
            WHERE event_id = %s
            """,
            (event["art_url"], event["art_mobile_url"], seen_at, rows[0][0])
        )
    else:
        cursor.execute(
            """
            INSERT INTO store_events (
                name, art_url, art_mobile_url, first_seen_at, last_seen_at
            )
            VALUES (%s, %s, %s, %s, %s)
            """,
            (event["name"], event["art_url"], event["art_mobile_url"],
             seen_at, seen_at)
        )

    return 1


def delete_expired_observations(cursor, retention_days, now):
    """Hourly rows age out; player_daily keeps their rollups forever."""
    cursor.execute(
        "DELETE FROM player_observations WHERE collected_at < %s",
        (now - timedelta(days=retention_days),)
    )
    return cursor.rowcount


def run_players(ctx):
    tracked = (
        apps_asked_in_run(ctx.cursor, ctx.run_id, SOURCE_CURRENT_PLAYERS)
        if ctx.replay else get_tracked_appids()
    )

    with ctx.step("fetch_players"):
        measurements, warnings = get_player_measurements(
            ctx.session, ctx.store, tracked
        )

    ctx.warn(*warnings)
    from_charts = get_catalog_from_valve_charts()

    if from_charts:
        # Games in Valve's top 100 join the catalog instead of being skipped
        # (ADR 5); catalog_daily fetches their Store details.
        with ctx.step("add_chart_games") as step:
            added = ensure_games(
                ctx.cursor,
                [row["appid"] for row in measurements
                 if row["source"] == "top100"],
                "valve_chart",
                ctx.load_time()
            )
            step["rows"] = len(added)

        if added:
            logging.info(
                "Added %s game(s) from Valve's top-100 chart to the catalog",
                len(added)
            )

    known = known_appids(ctx.cursor, [row["appid"] for row in measurements])
    loadable = [row for row in measurements if row["appid"] in known]
    skipped = [row for row in measurements if row["appid"] not in known]

    if skipped and not from_charts:
        logging.info(
            "%s top-100 games not in the catalog; skipped",
            sum(1 for row in skipped if row["source"] == "top100")
        )

    for row in skipped:
        if row["source"] == "direct":
            logging.info(
                "Tracked app %s has no games row yet (catalog_daily has not"
                " loaded it); skipped",
                row["appid"]
            )

    collected_at = ctx.load_time()

    with ctx.step("load_observations") as step:
        loaded = load_player_observations(
            ctx.cursor,
            loadable,
            ctx.run_id,
            collected_at
        )
        step["rows"] = loaded

    with ctx.step("daily_rollup"):
        rebuild_player_daily(ctx.cursor, ctx.run_id, collected_at)

    with ctx.step("most_played"):
        try:
            rollup_date, leaderboard = get_most_played(
                ctx.session, ctx.store
            )
            load_most_played(
                ctx.cursor, rollup_date, leaderboard, ctx.run_id
            )

            if from_charts:
                ensure_games(
                    ctx.cursor,
                    [row["appid"] for row in leaderboard],
                    "valve_chart",
                    ctx.load_time()
                )
        except ENRICHMENT_ERRORS as error:
            ctx.warn(f"Valve most-played leaderboard unavailable: {error}")

    ctx.counters.update(
        rows_extracted=len(measurements),
        rows_loaded=loaded,
        measurements_loaded=loaded
    )

    # Not when reprocessing: an old page says nothing about today's event.
    if not ctx.replay:
        with ctx.step("store_event") as step:
            try:
                ctx.pace("store")
                event = get_store_event(ctx.session, ctx.store)
                step["rows"] = record_store_event(
                    ctx.cursor, event, ctx.load_time()
                )
            except ENRICHMENT_ERRORS as error:
                ctx.warn(
                    "Steam's front page could not be read, so the dashboard"
                    f" may miss a Steam event: {error}"
                )

        retention_days = get_player_hourly_retention_days()

        with ctx.step("hourly_retention") as step:
            deleted = delete_expired_observations(
                ctx.cursor,
                retention_days,
                ctx.now_fn()
            )
            step["rows"] = deleted

        if deleted:
            logging.info(
                "Deleted %s player observations older than %s days",
                deleted,
                retention_days
            )


PLAYERS_JOB = Job(
    name="players_hourly",
    body=run_players,
    run_tables=("player_observations",),
    load_time_sql=(
        "SELECT MIN(collected_at) FROM player_observations WHERE run_id = %s"
    )
)
