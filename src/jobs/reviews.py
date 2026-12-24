"""reviews_daily: review summaries, review history and news for tracked apps.

The other catalog games get their review summaries from refresh_hourly
(ADR 6).
"""

import logging

from api.steam_api import (
    SOURCE_NEWS,
    SOURCE_REVIEW_HISTOGRAM,
    SOURCE_REVIEW_SUMMARY,
    get_review_summaries,
)
from config import get_tracked_appids
from jobs.base import Job
from jobs.loading import apps_asked_in_run, known_appids
from jobs.review_history import collect_histograms, collect_news


def load_review_observations(cursor, summaries, run_id, collected_at):
    cursor.executemany(
        """
        INSERT INTO review_observations (
            run_id, appid, collected_at, positive_reviews, negative_reviews,
            total_reviews, review_score_percent, review_score,
            review_score_desc
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        [
            (
                run_id,
                row["appid"],
                collected_at,
                row["positive_reviews"],
                row["negative_reviews"],
                row["total_reviews"],
                row["review_score_percent"],
                row["review_score"],
                row["review_score_desc"],
            )
            for row in summaries
        ]
    )
    return len(summaries)


def run_reviews(ctx):
    if ctx.replay:
        tracked = apps_asked_in_run(
            ctx.cursor,
            ctx.run_id,
            SOURCE_REVIEW_SUMMARY,
            SOURCE_REVIEW_HISTOGRAM,
            SOURCE_NEWS
        )
    else:
        tracked = get_tracked_appids()

    known = known_appids(ctx.cursor, tracked)
    appids = [appid for appid in tracked if appid in known]

    for appid in tracked:
        if appid not in known:
            logging.info(
                "Tracked app %s has no games row yet; reviews skipped",
                appid
            )

    with ctx.step("fetch_summaries"):
        summaries, warnings = get_review_summaries(
            ctx.session,
            appids,
            ctx.store,
            pace=lambda: ctx.pace("reviews"),
            keep_going=lambda: not ctx.out_of_time()
        )

    ctx.warn(*warnings)

    with ctx.step("load_summaries") as step:
        loaded = load_review_observations(
            ctx.cursor,
            summaries,
            ctx.run_id,
            ctx.load_time()
        )
        step["rows"] = loaded

    with ctx.step("histograms") as step:
        rollups = collect_histograms(ctx, appids, summaries)
        step["rows"] = rollups

    with ctx.step("news"):
        collect_news(ctx, appids)

    # New news events depend on what earlier runs stored, so they are only
    # logged; the counters stay the same when a run is reprocessed.
    ctx.counters.update(
        rows_extracted=len(summaries),
        rows_loaded=loaded + rollups,
        measurements_loaded=loaded
    )


REVIEWS_JOB = Job(
    name="reviews_daily",
    body=run_reviews,
    # Rollups and events are upserts keyed by period and gid; replaying the
    # run re-applies them without duplicates.
    run_tables=("review_observations", "review_reconciliation"),
    load_time_sql=(
        "SELECT MIN(collected_at) FROM review_observations WHERE run_id = %s"
    ),
    time_limit_minutes=15
)
