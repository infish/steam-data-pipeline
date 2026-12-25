"""Report how well the choice of the hourly player-count games works.

    PYTHONPATH=src python scripts/player_roster_report.py --days 7

It only reads (the usual MYSQL_* settings) and prints Markdown for the last
completed UTC days: whether extra readings changed a rank, what the 10%
margin did, what exploring found, how evenly the catalog is covered, and
what the requests cost. The rules are in src/jobs/player_roster.py.
"""

import argparse
import re
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from math import ceil

from database.mysql_database import get_connection
from jobs.player_counts import MAX_REQUESTS, PLAYER_COUNTS_JOB
from jobs.player_roster import (
    CORE_MARGIN_PERCENT,
    RANKING_DAYS,
    choose_core,
    rank_candidates,
    scheduled_readings,
)


# By Steam review totals, most reviewed first: (label, games). They do not
# depend on how often a game's players are counted.
POPULARITY_GROUPS = (
    ("500 most reviewed", 500),
    ("501 to 2,000", 1500),
    ("2,001 to 5,000", 3000),
    ("the rest", None),
)
PEAK_PERCENTILE = 5
# Distinct UTC hours with a count that make a day full.
FULL_DAY_HOURS = 20
# The first line of a run's warning, written by describe_incomplete in
# src/jobs/player_counts.py.
INCOMPLETE = re.compile(
    r"Player counts incomplete: (\d+) of (\d+) games answered"
    r"(?: \((\d+) over the)?"
)


def fetch(cursor, sql, params=()):
    cursor.execute(sql, params)
    return cursor.fetchall()


def table(header, rows):
    return [
        f"| {' | '.join(header)} |",
        f"|{' --- |' * len(header)}",
        *(f"| {' | '.join(str(cell) for cell in row)} |" for row in rows),
    ]


def share(part, whole):
    return f"{100 * part / whole:.0f}%" if whole else "—"


def count_swaps(before, after, candidates):
    """Core games replaced between two lists. A game that left because it
    had no reading made a vacancy, not a swap."""
    ranked = {game.appid for game in candidates}
    left = (set(before) - set(after)) & ranked
    return min(len(left), len(set(after) - set(before)))


def lowest_percentile(values, percent):
    """The nearest-rank percentile of a non-empty list."""
    return sorted(values)[max(ceil(len(values) * percent / 100), 1) - 1]


# ---- The five checks ------------------------------------------------------

def peaks_above_score(lists, peaks):
    """How many ranked games peaked above their score in its 7 days."""
    above = 0

    for day, roster in lists.items():
        window = [
            peaks.get(day - timedelta(days=ago), {})
            for ago in range(1, RANKING_DAYS + 1)
        ]

        for appid, (group, score) in roster.items():
            if group != "chart":
                above += max(
                    (day_peaks.get(appid, 0) for day_peaks in window)
                ) > score

    return above


def rank_section(lists, candidates, peaks):
    """Saved scores against the stored scheduled readings, and how many
    games peaked above their score."""
    saved = differ = 0

    for day, roster in lists.items():
        scores = {game.appid: game.score for game in candidates[day]}

        for appid, (group, score) in roster.items():
            if group != "chart":
                saved += 1
                differ += scores.get(appid) != score

    above = peaks_above_score(lists, peaks)
    return [
        "## 1. Can extra readings improve a rank?",
        "",
        "Scores must equal the highest scheduled reading of the 7 days"
        " before, whatever else was counted. Reprocessed runs can explain a"
        " difference.",
        "",
        f"- Saved scores that differ from the stored readings: {differ} of"
        f" {saved}",
        f"- Peaked above their score without gaining from it: {above} of"
        f" {saved}",
    ]


def margin_section(cores, candidates):
    """Daily swaps as saved and, from the same first list on the same
    readings, without a margin."""
    rows = []
    days = list(cores)
    without = cores[days[0]] if days else []

    for before, day in zip(days, days[1:]):
        size = len(cores[day])
        free = choose_core(candidates[day], without, size, 0)
        held_back = set(
            choose_core(candidates[day], cores[day], size, 0)
        ) - set(cores[day])
        rows.append((
            day,
            count_swaps(cores[before], cores[day], candidates[day]),
            count_swaps(without, free, candidates[day]),
            len(held_back),
        ))
        without = free

    lines = [
        f"## 2. Is the {CORE_MARGIN_PERCENT}% margin worthwhile?",
        "",
        "Both sides start from the first ranked list below. Held back:"
        " games left out that outscore a core game.",
        "",
    ]

    if not rows:
        return lines + ["Needs lists with core games on two days."]

    return lines + table(
        ("Day", "Swaps with the margin", "Swaps without", "Held back"), rows
    )


def explore_section(lists, cores, peaks, scheduled):
    explored = set()
    checked = above_score = above_peaks = 0

    for day, roster in lists.items():
        explorers = [
            appid for appid, (group, _) in roster.items()
            if group == "explore"
        ]
        explored.update(explorers)
        core = cores.get(day, [])
        core_peaks = [
            peaks[day][appid] for appid in core if appid in peaks.get(day, {})
        ]

        if not core_peaks:
            continue

        cutoff = min(roster[appid][1] for appid in core)
        peak_cutoff = lowest_percentile(core_peaks, PEAK_PERCENTILE)

        for appid in explorers:
            reading = scheduled.get(day, {}).get(appid)

            if reading is None or appid not in peaks[day]:
                continue

            checked += 1

            if reading < cutoff:
                above_score += peaks[day][appid] > cutoff
                above_peaks += peaks[day][appid] > peak_cutoff

    return [
        "## 3. Is exploring useful?",
        "",
        "Explorers whose scheduled reading that day was below the lowest"
        " core score, but whose peak was not. A peak is nearly always above"
        " a reading at a fixed hour, so judge the schedule by the second"
        f" comparison. Only days with counts in {FULL_DAY_HOURS} or more"
        " hours, for both kinds of games.",
        "",
        f"- Different games explored: {len(explored)}",
        f"- Peak above the lowest core score: {above_score} of {checked}",
        f"- Peak above the {PEAK_PERCENTILE}th percentile of the core games'"
        f" peaks: {above_peaks} of {checked}",
    ]


def coverage_section(cursor, days, scheduled):
    """Share of the games known on each day that have a scheduled reading,
    by review total."""
    games = fetch(
        cursor,
        """
        SELECT games.appid, games.first_seen_at
        FROM games
        LEFT JOIN (
            SELECT appid, MAX(total_reviews) AS reviews
            FROM review_observations
            GROUP BY appid
        ) AS reviewed ON reviewed.appid = games.appid
        ORDER BY COALESCE(reviewed.reviews, 0) DESC, games.appid
        """
    )
    groups = []
    start = 0

    for _, size in POPULARITY_GROUPS:
        end = len(games) if size is None else start + size
        groups.append(games[start:end])
        start = end

    rows = []

    for day in days:
        cells = []

        for group in groups:
            known = [appid for appid, seen in group if seen.date() <= day]
            read = scheduled.get(day, {})
            cells.append(
                share(sum(appid in read for appid in known), len(known))
            )

        rows.append((day, *cells))

    return [
        "## 4. Is the ranking representative?",
        "",
        "Games with a scheduled reading, by number of Steam reviews.",
        "",
        *table(
            ("Day", *(label for label, _ in POPULARITY_GROUPS)), rows
        ),
    ]


def cost_section(cursor, since, until):
    runs = fetch(
        cursor,
        """
        SELECT run.started_at, run.finished_at, run.status,
               run.warning_message, COUNT(raw.response_id),
               COUNT(DISTINCT IF(
                   raw.http_status IN (200, 404), raw.request_params_hash,
                   NULL
               ))
        FROM pipeline_runs AS run
        LEFT JOIN raw_api_responses AS raw
            ON raw.run_id = run.run_id
           AND raw.source = 'valve_current_players'
        WHERE run.job_name = %s AND run.status <> 'RUNNING'
          AND run.started_at >= %s AND run.started_at < %s
        GROUP BY run.run_id
        ORDER BY run.started_at
        """,
        (PLAYER_COUNTS_JOB.name, since, until)
    )
    by_day = defaultdict(list)

    for started, finished, status, warning, requests, answered in runs:
        expected, over = answered, 0
        incomplete = INCOMPLETE.search(warning or "")

        if incomplete:
            answered, expected, over = (
                int(number or 0) for number in incomplete.groups()
            )

        minutes = (
            (finished - started).total_seconds() / 60 if finished else 0
        )
        by_day[started.date()].append(
            (status == "FAILED", answered, expected, over, requests, minutes)
        )

    rows = []

    for day, day_runs in by_day.items():
        failed, answered, expected, over, requests, minutes = zip(*day_runs)
        rows.append((
            day,
            len(day_runs),
            sum(failed),
            f"{sum(answered):,} of {sum(expected):,}",
            f"{sum(expected) - sum(answered):,}",
            f"{sum(over):,}",
            f"{max(requests):,}",
            f"{max(minutes):.1f}",
        ))

    return [
        "## 5. Is it affordable?",
        "",
        f"Limits for one run: {MAX_REQUESTS} requests and"
        f" {PLAYER_COUNTS_JOB.time_limit_minutes} minutes. A failed run"
        " does not record how many games it left out.",
        "",
        *table(
            ("Day", "Runs", "Failed", "Games answered", "Not answered",
             "Of those over the limit", "Most requests in a run",
             "Longest run, minutes"),
            rows
        ),
    ]


# ---- Putting it together --------------------------------------------------

def report(cursor, today, days):
    """The report as Markdown, for the completed UTC days before today."""
    since = today - timedelta(days=days)
    period = [since + timedelta(days=number) for number in range(days)]

    lists = defaultdict(dict)  # {day: {appid: (group, score)}}

    for day, appid, group, score in fetch(
        cursor,
        """
        SELECT roster_date, appid, roster_group, score
        FROM player_hourly_roster
        WHERE roster_date >= %s AND roster_date < %s
        ORDER BY roster_date, score DESC, appid
        """,
        (since, today)
    ):
        lists[day][appid] = (group, score)

    cores = {
        day: core for day, roster in lists.items()
        if (core := [appid for appid, (group, _) in roster.items()
                     if group == "core"])
    }

    # The first list was ranked on the days before the period.
    first_reading_day = since - timedelta(days=RANKING_DAYS)
    readings = scheduled_readings(cursor, first_reading_day, today)
    candidates = {day: rank_candidates(readings, day) for day in lists}
    scheduled = defaultdict(dict)
    peaks = defaultdict(dict)
    # The peak of a partly measured day covers only the measured hours.
    full_day_peaks = defaultdict(dict)

    for appid, day, players in readings:
        scheduled[day][appid] = players

    for appid, day, players, hours in fetch(
        cursor,
        "SELECT appid, observation_date, peak_players, measured_hours"
        " FROM player_daily"
        " WHERE observation_date >= %s AND observation_date < %s",
        (first_reading_day, today)
    ):
        peaks[day][appid] = players

        if hours >= FULL_DAY_HOURS:
            full_day_peaks[day][appid] = players

    dates = f" ({min(lists)} to {max(lists)})" if lists else ""
    ranked_days = sum(
        any(group != "chart" for group, _ in roster.values())
        for roster in lists.values()
    )

    return "\n".join([
        "# Hourly player-count games",
        "",
        f"Lists: {len(lists)} days{dates}, {ranked_days} ranked",
        "",
        *rank_section(lists, candidates, peaks),
        "",
        *margin_section(cores, candidates),
        "",
        *explore_section(lists, cores, full_day_peaks, scheduled),
        "",
        *coverage_section(cursor, period, scheduled),
        "",
        *cost_section(cursor, since, today),
    ])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--days", type=int, default=7)
    args = parser.parse_args(argv)

    if args.days < 1:
        parser.error("--days must be at least 1")

    connection = get_connection()

    try:
        print(report(
            connection.cursor(), datetime.now(timezone.utc).date(), args.days
        ))
    finally:
        connection.close()


if __name__ == "__main__":
    main()
