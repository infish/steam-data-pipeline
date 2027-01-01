"""Pure data shaping for dashboard charts (no Streamlit or database access)."""

import re

import pandas as pd

from dashboard_style import JOB_EXPECTED_HOURS, time_ago


# A day's average is shown only when at least this many UTC hours were counted.
FULL_DAY_HOURS = 20


def hide_partial_averages(daily):
    """The days with the average missing where it covers too few hours.

    A partly measured day is usually measured at its busy hours, so its
    average reads too high. The peak stays.
    """
    return daily.assign(avg_players=daily["avg_players"].where(
        daily["measured_hours"] >= FULL_DAY_HOURS
    ))


def counted_once_a_day(daily):
    """True for a game asked once a day instead of every hour.

    daily: the game's mart_player_trends rows, oldest first. At least 4 of
    the latest 7 days with data must have only the scheduled count, so one
    day among the hourly games does not change the page.
    """
    return bool(daily["scheduled_only"].tail(7).sum() >= 4)


def hourly_series(measurements, now, days=14):
    """One row per UTC hour of the last `days` days, for a line chart.

    measurements: one game's player_observations rows, with run_id,
    collected_at, source_measured_at and current_players; now: naive UTC.
    Each hour has its newest count at the time it was measured
    (measurement_time: Valve's own time, otherwise the collection time).
    An hour without a count has NaN at the start of the hour, so the line
    breaks there. Two jobs counting in one hour still give one row.
    """
    counts = measurements[["run_id", "current_players"]].assign(
        measurement_time=pd.to_datetime(measurements["source_measured_at"])
        .fillna(pd.to_datetime(measurements["collected_at"]))
    )
    counts["hour"] = counts["measurement_time"].dt.floor("h")
    newest = (
        counts.sort_values(["measurement_time", "run_id"])
        .drop_duplicates("hour", keep="last")
        .set_index("hour")
    )
    last_hour = pd.Timestamp(now).floor("h")
    hours = pd.date_range(last_hour - pd.Timedelta(days, unit="D"),
                          last_hour, freq="h")
    series = newest[["measurement_time", "current_players"]].reindex(hours)
    series["measurement_time"] = series["measurement_time"].fillna(
        hours.to_series()
    )
    return series.reset_index(drop=True)


def with_missing_days(daily, date_column="observation_date"):
    """Add a NaN row for every calendar day without data, so lines break."""
    if daily.empty:
        return daily

    daily = daily.copy()
    daily[date_column] = pd.to_datetime(daily[date_column])
    days = pd.date_range(daily[date_column].min(), daily[date_column].max())
    return (
        daily.set_index(date_column)
        .reindex(days)
        .rename_axis(date_column)
        .reset_index()
    )


def price_steps(versions, until):
    """Points for a step chart of a game's price history in one currency.

    versions: game_price_history rows (valid_from, price_state, currency,
    final_price) for one game and country, oldest first. Each version starts
    a step at valid_from; the current one is extended to `until`. Versions
    without a price, or in another currency than the latest priced one, are
    NaN so the line breaks instead of mixing currencies.
    """
    columns = ["time", "price", "price_state"]

    if versions.empty:
        return pd.DataFrame(columns=columns)

    priced = versions[versions["price_state"] == "priced"]
    currency = priced["currency"].iloc[-1] if not priced.empty else None
    rows = []

    for version in versions.itertuples(index=False):
        price = (
            version.final_price / 100
            if version.price_state == "priced"
            and version.currency == currency
            else float("nan")
        )
        rows.append((version.valid_from, price, version.price_state))

    last = rows[-1]
    rows.append((until, last[1], last[2]))
    steps = pd.DataFrame(rows, columns=columns)
    steps["time"] = pd.to_datetime(steps["time"])
    return steps


def request_budget_usage(counts, windows, budget):
    """Requests in each budget's period against its plan.

    counts: {source: {period in days: requests in that many last days}};
    windows: {source: {5-minute window: requests}}, over the last 24 hours.
    Returns one row per budget.
    """
    rows = []

    for entry in budget:
        days = entry["period_days"]
        used = sum(
            counts.get(source, {}).get(days, 0) for source in entry["sources"]
        )
        window_totals = {}

        for source in entry["sources"]:
            for window, count in windows.get(source, {}).items():
                window_totals[window] = window_totals.get(window, 0) + count

        rows.append({
            "budget": entry["budget"],
            "period": "24 h" if days == 1 else f"{days} days",
            "requests": used,
            "planned": entry["planned"],
            "used_pct_of_plan": round(used / entry["planned"] * 100, 1),
            "busiest_5_min": max(window_totals.values(), default=0),
            "limit": entry["limit"],
            "within_limit": (
                entry["window_limit"] is None
                or max(window_totals.values(), default=0)
                <= entry["window_limit"]
            ),
        })

    return pd.DataFrame(rows)


def latest_values_identical(values, count=3):
    """True when the last `count` measured values are all the same.

    Missing values (runs that did not measure) are skipped, so a gap is not
    mistaken for a repeat. This is the stale-source warning from the
    September 2026 incident.
    """
    recent = pd.Series(values).dropna().tail(count)
    return len(recent) == count and recent.nunique() == 1


def hours(text):
    """The first number in a freshness value such as '1.33 h' or 'newest
    success younger than 1.5 h'; None when there is none."""
    match = re.search(r"(\d+(?:\.\d+)?)", str(text or ""))
    return float(match.group(1)) if match else None


def freshness_levels(freshness):
    """Per source, how much of its allowed age is left (1 = just fetched,
    0 = at the limit or older), for the freshness gauges."""
    levels = []

    for row in freshness.itertuples():
        age, limit = hours(row.age), hours(row.threshold)
        left = (
            None if age is None or not limit
            else max(0.0, min(1.0, 1 - age / limit))
        )
        levels.append({
            "source": row.source,
            "status": row.status,
            "age_hours": age,
            "limit_hours": limit,
            "left": left,
        })

    return levels


WEEKDAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")


def weekly_pattern(totals):
    """Average players by weekday and hour of the day.

    totals: one row per hourly run with `measured_at` (time-zone aware, in
    the time zone the pattern should use) and `players`. Returns 7 rows
    (Mon..Sun) by 24 columns (hours 0..23); a slot without data is NaN.
    """
    frame = pd.DataFrame({
        "weekday": totals["measured_at"].dt.weekday,
        "hour": totals["measured_at"].dt.hour,
        "players": totals["players"],
    })
    pattern = frame.pivot_table(
        index="weekday", columns="hour", values="players", aggfunc="mean"
    )
    return pattern.reindex(index=range(7), columns=range(24))


def rank_moves(leaderboard):
    """Climbers, fallers and newcomers in Valve's daily-peak top 100.

    leaderboard: one day's rows with `player_rank` and `last_week_rank`.
    Valve ranks beyond 100 too (a game at 148 last week that is 60 now
    climbed into the chart); None means unranked. Adds `places_moved`
    (positive: climbed) and returns (moved, newcomers).
    """
    ranked = leaderboard.copy()
    ranked["places_moved"] = ranked["last_week_rank"] - ranked["player_rank"]
    newcomers = ranked[
        ranked["last_week_rank"].isna() | (ranked["last_week_rank"] > 100)
    ]
    moved = ranked[ranked["places_moved"].notna()
                   & (ranked["places_moved"] != 0)]
    return moved, newcomers


# Biggest moves only compares games with at least this daily peak a week
# earlier, so a jump from 30 to 900 players does not top the chart.
MOVERS_MIN_PRIOR_PEAK = 2000


def top_movers(movers, min_prior_peak=MOVERS_MIN_PRIOR_PEAK, limit=15):
    """The biggest week-over-week moves among games that were not tiny.

    movers: one day's rows with `name`, `peak_players`, `prior_peak` (the
    daily peak a week earlier), `peak_change_pct_wow` and
    `observation_date`. A game going from 30 to 900 players is a +2,900%
    "move" that says little, so rows whose prior peak is missing, 0 or
    below `min_prior_peak` are dropped. Returns (shown, compared): the
    `limit` largest moves by size, sorted ascending by change for the bar
    chart, and how many games were left to compare after the filter.
    """
    prior = pd.to_numeric(movers["prior_peak"], errors="coerce")
    eligible = movers[prior.notna() & (prior > 0) & (prior >= min_prior_peak)]
    biggest = eligible.reindex(
        eligible["peak_change_pct_wow"].abs()
        .sort_values(ascending=False).index
    ).head(limit)
    return biggest.sort_values("peak_change_pct_wow"), len(eligible)


def review_mood(changes, min_new_reviews=100):
    """How a game's recent reviews compare with its lifetime share.

    changes: per game, `positive_then`/`total_then` (a summary about four
    weeks old) and `positive_now`/`total_now`. Games with fewer than
    min_new_reviews new reviews are left out: a handful of reviews swings
    the share by chance. Steam sometimes reclassifies reviews, so a change
    with fewer positive or more positive than new reviews is left out too.
    Returns the games with `new_reviews`, `recent_share`, `lifetime_share`
    and `mood_points` (recent minus lifetime, in percentage points).
    """
    frame = changes.copy()
    frame["new_reviews"] = frame["total_now"] - frame["total_then"]
    frame["new_positive"] = frame["positive_now"] - frame["positive_then"]
    frame = frame[
        (frame["new_reviews"] >= min_new_reviews)
        & (frame["new_positive"] >= 0)
        & (frame["new_positive"] <= frame["new_reviews"])
    ].copy()
    frame["recent_share"] = frame["new_positive"] / frame["new_reviews"] * 100
    frame["lifetime_share"] = (
        frame["positive_now"] / frame["total_now"] * 100
    )
    frame["mood_points"] = frame["recent_share"] - frame["lifetime_share"]
    return frame


def updates_by_game(events, days=7):
    """The updates that can be charted, grouped by game, newest first.

    events: the patch-notes posts with `appid`, `event_time`, `change_pct`
    and `has_data` (whether enough days were measured around it). Games are
    ordered by their biggest change either way. `crowded` is True where the
    game has another post within `days` UTC days: its effect then falls in
    the days this update is compared on. Posts without data count for that
    too, although they are not returned.
    """
    frame = events.sort_values(["appid", "event_time"])
    day_number = frame["event_time"].map(pd.Timestamp.toordinal)
    by_game = day_number.groupby(frame["appid"])
    frame["crowded"] = (
        (by_game.diff() <= days) | (by_game.diff(-1) >= -days)
    )
    frame = frame[frame["has_data"].astype(bool)].copy()
    frame["biggest"] = (
        frame["change_pct"].astype(float).abs()
        .groupby(frame["appid"]).transform("max")
    )
    return frame.sort_values(
        ["biggest", "appid", "event_time"], ascending=[False, True, False]
    ).drop(columns="biggest")


def percent_or_dash(value):
    """Format a share as "85.7%", or "—" when it is missing."""
    if value is None or pd.isna(value):
        return "—"
    return f"{float(value):.1f}%"


def no_price_label(is_free):
    """What to call a game the Store lists without a price.

    A paid game can lack a price too (not released yet, or no longer sold on
    its own), so only Steam's own is_free flag makes it "Free".
    """
    return "Free" if is_free == 1 else "No price"


def latest_share_text(reviews):
    """Lifetime positive share of the newest review row, or "—".

    Uses only the newest row: an older number is not shown in place of a
    newer NULL (for example a game whose reviews dropped to zero).
    """
    if reviews.empty:
        return "—"
    return percent_or_dash(reviews.iloc[-1]["positive_share_lifetime"])


def comparable_player_change(latest, previous, min_gap_minutes=30,
                             max_gap_minutes=90, min_overlap=0.9,
                             min_games=50):
    """Players change between two hourly runs, over the games in both.

    latest, previous: one run each, with appid, current_players and
    measured_at; previous may be empty.

    Returns (change, games_compared). change is None, so no "vs previous
    hour" is shown, when there is no previous run, when the runs are not
    about an hour apart, when either run is a partial fallback (fewer than
    min_games games, e.g. only the tracked games because Valve's chart
    failed), or when too few games appear in both runs.
    """
    if previous.empty or latest.empty:
        return None, 0

    both = latest[["appid", "current_players"]].merge(
        previous[["appid", "current_players"]],
        on="appid",
        suffixes=("_latest", "_previous"),
    )
    compared = len(both)

    gap = latest["measured_at"].max() - previous["measured_at"].max()
    gap_minutes = gap.total_seconds() / 60
    latest_games = latest["appid"].nunique()
    previous_games = previous["appid"].nunique()

    if not min_gap_minutes <= gap_minutes <= max_gap_minutes:
        return None, compared
    if min(latest_games, previous_games) < min_games:
        return None, compared
    if compared < min_overlap * max(latest_games, previous_games):
        return None, compared

    change = int(
        both["current_players_latest"].sum()
        - both["current_players_previous"].sum()
    )
    return change, compared


def job_health(runs, expected_jobs, late_fn, now):
    """Count healthy jobs out of all expected jobs.

    runs: the latest run of each job (newest first), with job_name, status,
        warning_message and finished_at.
    A job is healthy when its latest run succeeded, has no warning text and
    is not late by late_fn(job_name, finished_at, now). A job with no run
    counts as not healthy. Returns (healthy, len(expected_jobs)).
    """
    latest = runs.drop_duplicates("job_name").set_index("job_name")
    healthy = 0

    for job in expected_jobs:
        if job not in latest.index:
            continue

        run = latest.loc[job]
        warning = run["warning_message"]
        has_warning = (
            warning is not None and not pd.isna(warning) and warning != ""
        )

        if (
            run["status"] == "SUCCESS"
            and not has_warning
            and not late_fn(job, run["finished_at"], now)
        ):
            healthy += 1

    return healthy, len(expected_jobs)


SOURCE_LABELS = {
    "steamspy_all": "SteamSpy catalog",
    "steamspy_appdetails": "SteamSpy details",
    "store_appdetails": "Store details",
    "store_prices": "Store prices",
    "valve_top_concurrent": "Valve top-100 chart",
    "valve_most_played": "Valve most-played chart",
    "valve_current_players": "Player counts per game",
    "steam_review_summary": "Review summaries",
    "steam_review_histogram": "Review histograms",
    "steam_news": "Game updates",
    "steam_front_page": "Steam events",
}


def source_label(source):
    """A friendly name for a raw source, or the raw name when unknown."""
    return SOURCE_LABELS.get(source, source)


def _text(value):
    """value as a string, or "" when it is missing."""
    if value is None or pd.isna(value):
        return ""
    return str(value)


def short_error(text, limit=160):
    """The first line of an error, cut to limit characters with "…"."""
    first = _text(text).strip().splitlines()[0] if _text(text).strip() else ""
    first = first.rstrip(". ")

    return first if len(first) <= limit else first[:limit].rstrip() + "…"


def failed_step_name(steps):
    """The innermost failed step of a run (run_steps rows), or None.

    A step's parents open before it and fail with it, so the failed step
    with the highest position is the one where the error happened.
    """
    failed = steps[steps["status"] == "failed"]

    if failed.empty:
        return None

    return failed.sort_values("position")["step"].iloc[-1]


def attention_items(runs, checks, late_fn, now):
    """What needs attention on Pipeline, most serious first.

    runs: the latest run of each job (latest_runs()), with job_name, status,
        finished_at, warning_message and run_id, and optionally
        error_message and failed_step.
    checks: the current result of each data check (current_check_results()).
    late_fn: is_late(job_name, finished_at, now).

    Returns a list of {"level", "title", "detail", "source"} dicts, in this
    order: failed jobs, late jobs, overdue sources, other failing checks,
    sources never fetched, jobs that finished with warnings. A job appears
    at most once (a failed job that is also late is listed as failed).
    "source" is the raw freshness target for an overdue source, else None.
    """
    failed, late, overdue, failing, never, warned = [], [], [], [], [], []
    listed_jobs = set()
    latest = runs.drop_duplicates("job_name")

    def item(level, title, detail, source=None):
        return {
            "level": level, "title": title, "detail": detail,
            "source": source,
        }

    for run in latest.itertuples(index=False):
        job = run.job_name
        finished = time_ago(run.finished_at, now)

        if run.status == "FAILED":
            error = short_error(getattr(run, "error_message", None))
            step = _text(getattr(run, "failed_step", None))
            where = f" at `{step}`" if step else ""
            failed.append(item(
                "failed", f"`{job}` failed",
                f"Run {run.run_id} failed{where}: {error}. "
                f"It finished {finished}."
                if error else
                f"Run {run.run_id} failed{where}; it finished {finished}.",
            ))
            listed_jobs.add(job)
        elif late_fn(job, run.finished_at, now):
            late.append(item(
                "late", f"`{job}` is late",
                f"Last run finished {finished}. It should run every "
                f"{JOB_EXPECTED_HOURS[job]:g} h.",
            ))
            listed_jobs.add(job)

    for check in checks.itertuples(index=False):
        if check.check_name == "freshness":
            label = source_label(check.target)

            if check.status == "fail":
                overdue.append(item(
                    "failing", f"{label} overdue",
                    f"Newest data is {_text(check.observed_value)} old. "
                    f"Limit: {_text(check.threshold)}.",
                    check.target,
                ))
            elif (check.status == "warn"
                  and _text(check.observed_value) == "never fetched"):
                never.append(item(
                    "warning", f"{label} never fetched",
                    _text(check.details)
                    or "No successful response yet.",
                ))
        elif check.status == "fail":
            failing.append(item(
                "failing", f"Check {check.check_name} failing",
                _text(check.details) or _text(check.target),
            ))

    for run in latest.itertuples(index=False):
        warning = _text(run.warning_message)

        if warning and run.job_name not in listed_jobs:
            warned.append(item(
                "warning", f"`{run.job_name}` finished with warnings",
                warning,
            ))

    return failed + late + overdue + failing + never + warned


def _join_names(names):
    """"A", "A and B", "A, B and C"."""
    if len(names) == 1:
        return names[0]
    return f"{', '.join(names[:-1])} and {names[-1]}"


def attention_headline(items):
    """One line for the Overview banner, or None when all is well.

    items: attention_items(). Overdue sources are named; anything else is
    counted.
    """
    if not items:
        return None

    overdue = [source_label(item["source"]) for item in items
               if item["source"]]

    if overdue:
        headline = f"{_join_names(overdue)} overdue."
        if len(overdue) == len(items):
            headline += " Other data is fresh."
        return headline

    if len(items) == 1:
        return "1 thing needs attention."
    return f"{len(items)} things need attention."


def catalog_share_text(with_details, tracked):
    """ "12.3% of the catalog", or "—" when the catalog is empty."""
    if not tracked or pd.isna(tracked) or with_details is None \
            or pd.isna(with_details):
        return "—"
    return f"{with_details / tracked * 100:.1f}% of the catalog"


def exact_values(df, columns, sort_by, ascending=False, limit=None):
    """A chart's numbers as a small table for "Show exact values".

    columns maps the frame's column names to the headers people see; only
    those columns are kept. Rows are sorted by `sort_by` (the original
    name) and cut to `limit`. Missing values stay missing, so a day without
    data is a row of blanks (shown as "—"), matching the chart's gap.
    """
    table = df.sort_values(sort_by, ascending=ascending, na_position="last")

    if limit is not None:
        table = table.head(limit)

    return table[list(columns)].rename(columns=columns).reset_index(drop=True)


def query_appid(value, known_appids):
    """The game a web address asks for (`?appid=730`), if it is known.

    value is st.query_params' raw value: text, a list when the parameter is
    repeated (the last one wins), or None. Returns None for a missing,
    broken or unknown id, so the page picks a game itself.
    """
    if isinstance(value, (list, tuple)):
        value = value[-1] if value else None

    try:
        appid = int(value)
    except (TypeError, ValueError):
        return None

    return appid if appid in set(known_appids) else None


def games_worth_opening(player_days, known_appids):
    """The games Game detail may open by itself, never an empty list.

    player_days has one row per game with player data: appid, recent_days
    (days in the last 14 with at least 12 measured hours) and is_current
    (measured today or yesterday). Prefers current games with at least a
    week of such days, so the page has charts to show; then any game with
    such a day, before those counted once a day; then any game with player
    data; then the first known game.
    """
    known = list(known_appids)
    usable = player_days[player_days["appid"].isin(known)]
    good = usable[(usable["recent_days"] >= 7) & (usable["is_current"] == 1)]

    hourly = usable[usable["recent_days"] > 0]

    for games in (good, hourly, usable):
        if not games.empty:
            return [int(appid) for appid in games["appid"]]

    return known[:1]


def chart_clicked_appid(event):
    """The appid of the bar clicked in a chart, or None.

    event is st.plotly_chart's selection; each bar carries its appid as the
    last customdata value. Streamlit sends customdata as a list or, for bar
    charts, as a dict numbered "0", "1", ...
    """
    points = (event or {}).get("selection", {}).get("points", [])

    for point in points:
        customdata = point.get("customdata")

        if isinstance(customdata, dict):
            customdata = [customdata[k] for k in sorted(customdata, key=int)]

        if customdata:
            return int(customdata[-1])

    return None


def table_clicked_appid(event, appids):
    """The appid of the row clicked in a table, or None.

    event is st.dataframe's selection; appids lists each row's appid in
    the table's original order (Streamlit reports that position even when
    the reader sorted the table).
    """
    selection = (event or {}).get("selection", {})
    rows = list(selection.get("rows", []))
    rows += [cell[0] for cell in selection.get("cells", [])]

    if not rows:
        return None

    return int(appids.iloc[rows[0]])
