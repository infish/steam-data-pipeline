"""player_counts_hourly: Valve's player count, one request per game.

players_hourly only covers Valve's top 100 and the tracked games. This job
asks for the others: recently charted games every hour, and every catalog
game once a day at its own fixed UTC hour, CRC32(appid) % 24. The counts go
to the same tables.
"""

import logging
from datetime import timedelta

from api.steam_api import (
    SOURCE_CURRENT_PLAYERS,
    STEAM_CURRENT_PLAYERS_URL,
    get_player_counts,
)
from config import get_player_counts_daily, get_player_counts_hourly_games
from ingest.raw_store import request_hash
from jobs.base import Job
from jobs.loading import apps_asked_in_run
from jobs.players import (
    PLAYERS_JOB,
    load_player_observations,
    rebuild_player_daily,
)


# At 1.2 s a request, 18 of the run's 20 minutes.
MAX_REQUESTS = 900
CHART_DAYS = 7


def chart_games(cursor, today, limit):
    """Games in Valve's top 100 on the 7 completed UTC days before today,
    best rank first."""
    cursor.execute(
        """
        SELECT appid
        FROM player_daily
        WHERE observation_date >= %s AND observation_date < %s
          AND best_rank IS NOT NULL
        GROUP BY appid
        ORDER BY MIN(best_rank), appid
        LIMIT %s
        """,
        (today - timedelta(days=CHART_DAYS), today, limit)
    )
    return [row[0] for row in cursor.fetchall()]


def daily_games(cursor, utc_hour):
    """Games whose fixed hour is utc_hour, longest without an answer first.

    A game left out of a run, or refused, is then first in its hour the next
    day. A 404 is an answer (Valve has no count for the game), so such games
    do not stay at the front.
    """
    cursor.execute(
        "SELECT appid FROM games WHERE MOD(CRC32(appid), 24) = %s"
        " ORDER BY appid",
        (utc_hour,)
    )
    hashes = {
        row[0]: request_hash(STEAM_CURRENT_PLAYERS_URL, {"appid": row[0]})
        for row in cursor.fetchall()
    }

    if not hashes:
        return []

    # Through the index on (source, request_params_hash, fetched_at).
    cursor.execute(
        f"""
        SELECT request_params_hash, MAX(fetched_at)
        FROM raw_api_responses
        WHERE source = %s
          AND request_params_hash IN ({", ".join(["%s"] * len(hashes))})
          AND http_status IN (200, 404)
        GROUP BY request_params_hash
        """,
        (SOURCE_CURRENT_PLAYERS, *hashes.values())
    )
    answered = dict(cursor.fetchall())
    never = [appid for appid in hashes if hashes[appid] not in answered]
    before = [appid for appid in hashes if hashes[appid] in answered]
    # Both are in app ID order, and sorting keeps it for equal times.
    return never + sorted(before, key=lambda appid: answered[hashes[appid]])


def counted_since(cursor, hour_start):
    """Games with a count measured in the UTC hour that starts then."""
    # Counts are collected after they are measured; the collected_at
    # condition (an hour of slack for clock differences) uses its index.
    cursor.execute(
        """
        SELECT DISTINCT appid
        FROM player_observations
        WHERE collected_at >= %s
          AND COALESCE(source_measured_at, collected_at) >= %s
          AND COALESCE(source_measured_at, collected_at) < %s
        """,
        (
            hour_start - timedelta(hours=1),
            hour_start,
            hour_start + timedelta(hours=1),
        )
    )
    return {row[0] for row in cursor.fetchall()}


def plan_counts(hourly, daily, counted, max_requests=MAX_REQUESTS):
    """Return (appids to ask, how many the limit left out): hourly games
    first, each once, without those already counted this hour."""
    due = [
        appid for appid in dict.fromkeys([*hourly, *daily])
        if appid not in counted
    ]
    return due[:max_requests], max(len(due) - max_requests, 0)


def plan_run(cursor, now):
    hour_start = now.replace(minute=0, second=0, microsecond=0)
    return plan_counts(
        chart_games(cursor, now.date(), get_player_counts_hourly_games()),
        daily_games(cursor, now.hour) if get_player_counts_daily() else [],
        counted_since(cursor, hour_start),
        MAX_REQUESTS
    )


def describe_incomplete(answered, asked, planned, left_out):
    """The warning for a run without an answer from every game that was due,
    or None. planned were to be asked; left_out were over the limit."""
    parts = [
        text for number, text in (
            (left_out, f"{left_out} over the {MAX_REQUESTS} limit"),
            (planned - asked, f"{planned - asked} not reached"),
            (asked - answered, f"{asked - answered} failed"),
        ) if number
    ]

    if not parts:
        return None

    return (
        f"Player counts incomplete: {answered} of {planned + left_out}"
        f" games answered ({', '.join(parts)})"
    )


def run_player_counts(ctx):
    # Fixed before the first request: a run that passes the full hour still
    # belongs to the hour its games were due in.
    collected_at = ctx.load_time()

    with ctx.step("plan") as step:
        if ctx.replay:
            appids, left_out = apps_asked_in_run(
                ctx.cursor, ctx.run_id, SOURCE_CURRENT_PLAYERS
            ), 0
        else:
            appids, left_out = plan_run(ctx.cursor, collected_at)

        step["rows"] = len(appids)

    asked = 0

    def pace():
        nonlocal asked
        asked += 1
        ctx.pace("players")

    with ctx.step("fetch_counts"):
        measurements, without_count, warnings = get_player_counts(
            ctx.session,
            appids,
            ctx.store,
            pace=pace,
            keep_going=lambda: not ctx.out_of_time()
        )

    answered = len(measurements) + len(without_count)

    if asked and not answered:
        raise RuntimeError(
            f"No game answered ({asked} of {len(appids)} asked):"
            f" {warnings[0]}"
        )

    incomplete = describe_incomplete(answered, asked, len(appids), left_out)

    if incomplete:
        ctx.warn(incomplete)

    ctx.warn(*warnings)

    if without_count:
        logging.info(
            "Valve has no player count for %s game(s)", len(without_count)
        )

    with ctx.step("load_observations") as step:
        loaded = load_player_observations(
            ctx.cursor, measurements, ctx.run_id, collected_at
        )
        step["rows"] = loaded

    with ctx.step("daily_rollup"):
        rebuild_player_daily(ctx.cursor, ctx.run_id, collected_at)

    ctx.counters.update(
        rows_extracted=len(measurements),
        rows_loaded=loaded,
        measurements_loaded=loaded
    )


PLAYER_COUNTS_JOB = Job(
    name="player_counts_hourly",
    body=run_player_counts,
    run_tables=("player_observations",),
    load_time_sql=PLAYERS_JOB.load_time_sql,
    time_limit_minutes=20
)
