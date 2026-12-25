"""Which games player_counts_hourly asks for every hour.

An hourly game gets 168 chances a week to show a high count, a once-a-day
game gets 7. So games are ranked only by their scheduled reading, the count
in their own fixed UTC hour (player_daily.scheduled_players): being asked
more often cannot improve a rank. Core games stay until another game scores
clearly more; explorers are on the list for one day. The list is chosen once
per UTC day and saved in player_hourly_roster.
"""

from collections import Counter
from dataclasses import dataclass
from datetime import date, timedelta


# Completed UTC days before today that count for a score or a chart rank.
RANKING_DAYS = 7
# How much more a game must score to replace a core game.
CORE_MARGIN_PERCENT = 10
# Ranking starts once a completed day has scheduled readings for this share
# of the catalog.
RANKING_MIN_COVERAGE_PERCENT = 80
# Fewer readings than this say nothing about growth.
MIN_GROWTH_READINGS = 3
MAX_GROWTH = 2


@dataclass(frozen=True)
class Candidate:
    """A game with at least one scheduled reading in the ranking days."""

    appid: int
    # The highest reading.
    score: int
    # Days with a reading.
    coverage_days: int
    # Oldest first.
    readings: tuple


# ---- The rules, without a database ----------------------------------------

def choose_core(
    candidates, previous_core, size, margin_percent=CORE_MARGIN_PERCENT
):
    """Return the core games, strongest first.

    Previous core games stay, vacancies go to the best others, and then the
    strongest challenger replaces the weakest core game for as long as it
    scores at least margin_percent more. Ties go to the lower app ID.
    """
    ranked = sorted(candidates, key=lambda game: (-game.score, game.appid))
    previous = set(previous_core)
    core = [game for game in ranked if game.appid in previous][:size]
    others = [game for game in ranked if game.appid not in previous]
    vacancies = size - len(core)
    core += others[:vacancies]
    core.sort(key=lambda game: (game.score, -game.appid))

    # Pairing them off once is the same as repeating the comparison: the
    # next challenger is never stronger than one that just got in.
    for place, challenger in zip(range(len(core)), others[vacancies:]):
        weakest = core[place].score

        if not (
            challenger.score > weakest
            and challenger.score * 100 >= weakest * (100 + margin_percent)
        ):
            break

        core[place] = challenger

    core.sort(key=lambda game: (-game.score, game.appid))
    return [game.appid for game in core]


def priority(candidate):
    """Score times growth: the newest reading over the average of the
    earlier ones, between 1 and 2. Games near the cutoff or growing fast
    come first."""
    *earlier, newest = candidate.readings

    if len(candidate.readings) < MIN_GROWTH_READINGS:
        growth = 1
    elif sum(earlier) == 0:
        growth = MAX_GROWTH if newest > 0 else 1
    else:
        growth = min(max(newest * len(earlier) / sum(earlier), 1), MAX_GROWTH)

    return candidate.score * growth


def choose_explorers(candidates, core, last_monitored, size):
    """Return the games to explore for a day: never monitored hourly first,
    then those waiting longest, by priority among equals.

    last_monitored maps an app to its last day on any list; apps that never
    were on one have no entry.
    """
    taken = set(core)
    waiting = sorted(
        (game for game in candidates if game.appid not in taken),
        key=lambda game: (
            last_monitored.get(game.appid, date.min),
            -priority(game),
            game.appid,
        )
    )
    return [game.appid for game in waiting[:size]]


# ---- Reading and saving ---------------------------------------------------

def scheduled_readings(cursor, since, until):
    """(appid, day, players) of every scheduled reading from since up to,
    not including, until; oldest first."""
    cursor.execute(
        """
        SELECT appid, observation_date, scheduled_players
        FROM player_daily
        WHERE observation_date >= %s AND observation_date < %s
          AND scheduled_players IS NOT NULL
        ORDER BY observation_date, appid
        """,
        (since, until)
    )
    return cursor.fetchall()


def rank_candidates(readings, today):
    """Candidates for today from scheduled_readings rows."""
    since = today - timedelta(days=RANKING_DAYS)
    by_app = {}

    for appid, day, players in readings:
        if since <= day < today:
            by_app.setdefault(appid, []).append(players)

    return [
        Candidate(appid, max(players), len(players), tuple(players))
        for appid, players in by_app.items()
    ]


def catalog_is_sampled(cursor, readings):
    """Whether any single day has readings for enough of the catalog."""
    if not readings:
        return False

    cursor.execute("SELECT COUNT(*) FROM games")
    ((games,),) = cursor.fetchall()
    best_day = max(Counter(day for _, day, _ in readings).values())
    return best_day * 100 >= games * RANKING_MIN_COVERAGE_PERCENT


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
        (today - timedelta(days=RANKING_DAYS), today, limit)
    )
    return [row[0] for row in cursor.fetchall()]


def saved_roster(cursor, today):
    """The day's saved list: core, then explorers, highest score first;
    chart games by their best rank."""
    cursor.execute(
        """
        SELECT roster.appid
        FROM player_hourly_roster AS roster
        WHERE roster.roster_date = %s
        ORDER BY
            FIELD(roster.roster_group, 'core', 'explore', 'chart'),
            roster.score DESC,
            IF(roster.roster_group = 'chart', (
                SELECT MIN(daily.best_rank)
                FROM player_daily AS daily
                WHERE daily.appid = roster.appid
                  AND daily.observation_date >= %s
                  AND daily.observation_date < %s
            ), NULL),
            roster.appid
        """,
        (today, today - timedelta(days=RANKING_DAYS), today)
    )
    return [row[0] for row in cursor.fetchall()]


def previous_core_games(cursor, today):
    """The core games of the newest earlier list that has any."""
    cursor.execute(
        """
        SELECT appid
        FROM player_hourly_roster
        WHERE roster_group = 'core'
          AND roster_date = (
              SELECT MAX(roster_date)
              FROM player_hourly_roster
              WHERE roster_group = 'core' AND roster_date < %s
          )
        """,
        (today,)
    )
    return [row[0] for row in cursor.fetchall()]


def last_monitored_days(cursor, today):
    cursor.execute(
        """
        SELECT appid, MAX(roster_date)
        FROM player_hourly_roster
        WHERE roster_date < %s
        GROUP BY appid
        """,
        (today,)
    )
    return dict(cursor.fetchall())


def build_roster(cursor, today, hourly, explore):
    """Return [(appid, group, score, coverage_days)] for a new list."""
    readings = scheduled_readings(
        cursor, today - timedelta(days=RANKING_DAYS), today
    )
    candidates = rank_candidates(readings, today)
    by_app = {game.appid: game for game in candidates}

    if not catalog_is_sampled(cursor, readings):
        return [
            (appid, "chart", None,
             by_app[appid].coverage_days if appid in by_app else 0)
            for appid in chart_games(cursor, today, hourly)
        ]

    # More explorers than hourly games is not an error, so that turning the
    # hourly games down or off needs no second setting.
    explore = min(explore, hourly)
    core = choose_core(
        candidates, previous_core_games(cursor, today), hourly - explore
    )
    explorers = choose_explorers(
        candidates, core, last_monitored_days(cursor, today), explore
    )
    return [
        (appid, group, by_app[appid].score, by_app[appid].coverage_days)
        for group, appids in (("core", core), ("explore", explorers))
        for appid in appids
    ]


def todays_roster(cursor, today, hourly, explore, now):
    """Return the games to ask every hour of this UTC day, core first.

    The first call of a day chooses and saves the list, later calls reuse
    it. A lower hourly number applies at once by cutting the list short; a
    higher one, and any change of explore, from the next day.
    """
    if hourly == 0:
        return []

    roster = saved_roster(cursor, today)

    if not roster:
        cursor.executemany(
            """
            INSERT INTO player_hourly_roster (
                roster_date, appid, roster_group, score, coverage_days,
                created_at
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            [
                (today, *row, now)
                for row in build_roster(cursor, today, hourly, explore)
            ]
        )
        roster = saved_roster(cursor, today)

    return roster[:hourly]
