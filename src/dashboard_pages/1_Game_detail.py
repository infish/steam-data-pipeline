"""Game detail: one game's players, reviews, price, updates and attributes."""

import random

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard_common import (
    cache_note,
    cached_read_sql,
    day_text,
    format_number,
    format_prague_time,
    steamspy_frozen_note,
    to_prague,
)
from dashboard_data import (
    FULL_DAY_HOURS,
    counted_once_a_day,
    exact_values,
    games_worth_opening,
    hide_partial_averages,
    hourly_series,
    latest_share_text,
    latest_values_identical,
    no_price_label,
    price_steps,
    query_appid,
    with_missing_days,
)
from dashboard_style import (
    DATE_COLUMN,
    TIME_COLUMN,
    card,
    compact,
    count_ticks,
    date_axis,
    frozen_note,
    game_art_credit,
    game_art_css,
    line,
    page_header,
    rank_axis,
    show,
    show_exact_values,
    style,
    tokens,
)


page_header(
    "Game detail",
    "Everything collected for one game: players, reviews, price, updates "
    "and Store attributes.",
    backdrop=None,
)

games = cached_read_sql("""
    SELECT games.appid, games.name
    FROM games
    WHERE EXISTS (SELECT 1 FROM player_daily
                  WHERE player_daily.appid = games.appid)
       OR EXISTS (SELECT 1 FROM game_details
                  WHERE game_details.appid = games.appid)
    ORDER BY games.name, games.appid
""")

if games.empty:
    st.info("No game has player data or Store details yet.")
    st.stop()

names = dict(zip(games["appid"].astype(int), games["name"]))
# A game clicked on Overview arrives as ?appid=730. The address follows the
# dropdown, so a game's page can be bookmarked or shared.
wanted = query_appid(st.query_params.get_all("appid"), names)
opened = wanted

if opened is None:
    # Opened without a game: show a random one that has player data. The
    # choice stays outside the query cache, so each visit gets a new game.
    opened = random.choice(games_worth_opening(
        cached_read_sql("""
            SELECT appid,
                   SUM(observation_date >= UTC_DATE() - INTERVAL 13 DAY
                       AND measured_hours >= 12) AS recent_days,
                   MAX(observation_date) >= UTC_DATE() - INTERVAL 1 DAY
                       AS is_current
            FROM mart_player_trends
            GROUP BY appid
        """),
        names,
    ))

appid = st.selectbox(
    "Game",
    list(names),
    index=list(names).index(opened),
    format_func=lambda value: f"{names[value]} ({value})",
    label_visibility="collapsed",
)
if appid != wanted:
    # Only on a change: writing the same address again adds a step to the
    # browser's history, and Back would then need two presses.
    st.query_params["appid"] = str(appid)

st.html(f"<style>{game_art_css(appid)}</style>")

# ---- Data ---------------------------------------------------------------

details = cached_read_sql(
    "SELECT * FROM game_details WHERE appid = %s", params=(appid,)
)
daily = cached_read_sql(
    """
        SELECT observation_date, peak_players, avg_players, avg_players_7d,
               best_rank, peak_change_pct_wow, measured_hours,
               scheduled_players, scheduled_only
        FROM mart_player_trends
        WHERE appid = %s
        ORDER BY observation_date
    """,
    params=(appid,)
)
reviews = cached_read_sql(
    """
        SELECT observation_date, total_reviews, positive_share_lifetime,
               positive_share_30d, sentiment_drift_points, new_reviews,
               review_score_desc
        FROM mart_review_trends
        WHERE appid = %s
        ORDER BY observation_date
    """,
    params=(appid,)
)
price = cached_read_sql(
    "SELECT * FROM mart_price_status WHERE appid = %s", params=(appid,)
)
events = cached_read_sql(
    """
        SELECT event_time, title, url
        FROM game_events
        WHERE appid = %s AND is_patch_notes AND is_developer_post
        ORDER BY event_time DESC
    """,
    params=(appid,)
)
latest_players = cached_read_sql(
    """
        SELECT current_players, player_rank,
               COALESCE(source_measured_at, collected_at) AS measured_at
        FROM player_observations
        WHERE appid = %s
        ORDER BY run_id DESC
        LIMIT 1
    """,
    params=(appid,)
)
reviews_collected = cached_read_sql(
    """
        SELECT MAX(collected_at) AS reviews_collected_at
        FROM review_observations
        WHERE appid = %s
    """,
    params=(appid,)
)
publisher = cached_read_sql(
    "SELECT publisher FROM games WHERE appid = %s", params=(appid,)
)

# ---- Header ---------------------------------------------------------------

st.header(names[appid], divider="orange")
badges = []

if not details.empty:
    row = details.iloc[0]

    if row["is_free"] == 1:
        badges.append(":blue-badge[Free to play]")
    elif row["is_free"] == 0:
        badges.append(":gray-badge[Paid]")

    for label, column in (("Windows", "platform_windows"),
                          ("macOS", "platform_mac"),
                          ("Linux", "platform_linux")):
        if row[column] == 1:
            badges.append(f":gray-badge[{label}]")

    if row["store_available"] == 0:
        badges.append(":orange-badge[:material/warning: not on the Store]")

if not reviews.empty and reviews.iloc[-1]["review_score_desc"]:
    badges.append(f":green-badge[{reviews.iloc[-1]['review_score_desc']}]")

if badges:
    st.markdown(" ".join(badges))


def measured_text(frame, column):
    """Prague time of a frame's first value, or "—" when there is none."""
    if frame.empty or pd.isna(frame.iloc[0][column]):
        return "—"
    return format_prague_time(frame.iloc[0][column])


st.caption(
    f"Players measured {measured_text(latest_players, 'measured_at')}. "
    "Reviews from "
    f"{measured_text(reviews_collected, 'reviews_collected_at')}."
)
st.caption(game_art_credit(
    None if publisher.empty else publisher.iloc[0]["publisher"]
))

now, average, rank, share, current_price = st.columns(5)
now.metric(
    "Players now",
    compact(latest_players.iloc[0]["current_players"])
    if not latest_players.empty else "N/A",
    border=True,
    help=(
        f"{format_number(latest_players.iloc[0]['current_players'])} "
        "players, Valve's latest count for this game "
        f"({format_prague_time(latest_players.iloc[0]['measured_at'])})."
        if not latest_players.empty else "No measurement yet."
    ),
)
once_a_day = not daily.empty and counted_once_a_day(daily)
# Today is not a full day yet, so the newest change is usually yesterday's.
week_changes = (
    daily if daily.empty else daily.dropna(subset=["peak_change_pct_wow"])
)
average.metric(
    "7-day avg",
    "N/A" if daily.empty
    # Its one day among the hourly games is not a 7-day average.
    else "—" if once_a_day or pd.isna(daily.iloc[-1]["avg_players_7d"])
    else compact(daily.iloc[-1]["avg_players_7d"]),
    delta=(
        # The day without its year: the tile has no room for more.
        f"{week_changes.iloc[-1]['peak_change_pct_wow']:+.1f}% WoW, "
        f"{day_text(week_changes.iloc[-1]['observation_date'])[:-5]}"
        if not week_changes.empty else None
    ),
    border=True,
    help=(
        "Average players over the last 7 UTC days, from the days with counts "
        f"in at least {FULL_DAY_HOURS} hours; — when there are none. The "
        "delta compares the named day with the same day a week earlier "
        "(WoW): the peaks of two full days, or the single counts of a game "
        "counted once a day."
    ),
)
rank.metric(
    "Rank",
    f"#{int(daily.iloc[-1]['best_rank'])}"
    if not daily.empty and pd.notna(daily.iloc[-1]["best_rank"]) else "—",
    border=True,
    help="Best rank today in Valve's top-100 concurrent-player chart.",
)
share.metric(
    "Positive",
    latest_share_text(reviews),
    delta=(
        f"{reviews.iloc[-1]['sentiment_drift_points']:+.1f} pts, 30 d"
        if not reviews.empty
        and pd.notna(reviews.iloc[-1]["sentiment_drift_points"]) else None
    ),
    border=True,
    help=(
        "Share of positive reviews, lifetime, from Steam's review summary; "
        "the delta is the last 30 days' share minus the lifetime share (sentiment "
        "drift). Reviews are collected for tracked games only."
    ),
)

if price.empty:
    price_text, price_delta = "N/A", None
else:
    status = price.iloc[0]

    if status["price_state"] == "priced":
        price_text = (
            f"{status['current_final_price'] / 100:,.2f} {status['currency']}"
        )
        price_delta = (
            f"-{int(status['discount_percent'])}% sale"
            if status["on_sale"] else None
        )
    else:
        price_text = {
            "no_price": no_price_label(
                None if details.empty else details.iloc[0]["is_free"]
            ),
            "unavailable": "Unavailable",
        }.get(status["price_state"], status["price_state"])
        price_delta = None

current_price.metric(
    "Price",
    price_text,
    delta=price_delta,
    delta_color="off",
    border=True,
    help="Steam Store price from the latest daily check.",
)

players_tab, reviews_tab, price_tab, updates_tab, about_tab = st.tabs([
    ":material/group: Players",
    ":material/reviews: Reviews",
    ":material/sell: Price",
    ":material/update: Updates",
    ":material/info: About",
])

# ---- Players --------------------------------------------------------------

with players_tab:
    if daily.empty:
        st.info("No daily player data for this game yet.")
    else:
        with card(
            "Daily players",
            "One Valve player count a day, always at about the same hour. "
            "It shows the trend, not the day's peak. Gaps are days without "
            "that count; dotted lines are the developer's patch notes."
            if once_a_day else
            "Valve player counts per UTC day: the peak, the average, and the "
            "7-day rolling average. The average is shown only for days with "
            f"counts in at least {FULL_DAY_HOURS} hours. Today's peak can "
            "still rise. Gaps are days without data; dotted lines are the "
            "developer's patch notes."
        ):
            filled = with_missing_days(hide_partial_averages(daily))
            # Column: (name in the chart, name in the table).
            shown_players = (
                {"scheduled_players": ("Players", "Players")}
                if once_a_day else
                {
                    "peak_players": ("Daily peak", "Peak"),
                    "avg_players": ("Daily average", "Average"),
                    "avg_players_7d": ("7-day average", "7-day avg"),
                }
            )
            figure = line(
                filled,
                "observation_date",
                {column: name
                 for column, (name, _) in shown_players.items()},
            )
            first, last = filled["observation_date"].min(), \
                filled["observation_date"].max()

            for event_time in pd.to_datetime(events["event_time"]):
                if first <= event_time <= last + pd.Timedelta(1, unit="D"):
                    figure.add_vline(
                        x=event_time,
                        line_dash="dot",
                        line_width=1,
                        line_color=tokens().muted,
                    )

            show(figure)
            show_exact_values(
                exact_values(
                    # Whole players, so the table reads like the chart.
                    filled.round({"avg_players": 0, "avg_players_7d": 0}),
                    {"observation_date": "UTC day",
                     **{column: header
                        for column, (_, header) in shown_players.items()}},
                    sort_by="observation_date",
                    limit=14,
                ),
                column_config={
                    "UTC day": st.column_config.DateColumn(
                        format=DATE_COLUMN),
                    **{header: st.column_config.NumberColumn(
                        format="localized")
                       for _, header in shown_players.values()},
                },
            )

        if filled["best_rank"].notna().any():
            with card(
                "Top-100 rank",
                "Best rank per UTC day; gaps are days outside the top 100."
            ):
                figure = line(
                    filled,
                    "observation_date",
                    {"best_rank": "Best rank"},
                    height=240,
                    y_format="d",
                )
                figure.update_yaxes(**rank_axis(filled["best_rank"]))
                show(figure)

    # A game counted once a day has nothing to show per hour.
    hourly = hourly_series(
        cached_read_sql(
            """
                SELECT run_id, collected_at, source_measured_at,
                       current_players
                FROM player_observations WHERE appid = %s
            """,
            params=(appid,)
        ),
        pd.Timestamp.now(tz="UTC").tz_localize(None),
    )

    if not once_a_day and hourly["current_players"].notna().any():
        with card(
            "Hourly players, last 14 days",
            "Prague time; Valve's measurement time when given, otherwise "
            "collection time. An hour without a count leaves a gap."
        ):
            hourly["measurement_time"] = to_prague(hourly["measurement_time"])
            show(line(
                hourly,
                "measurement_time",
                {"current_players": "Current players"},
                height=280,
                dates="time",
            ))

            peak_hour = cached_read_sql(
                "SELECT typical_peak_hour_prague, days_with_that_peak_hour,"
                " days_counted FROM mart_player_peak_hours WHERE appid = %s",
                params=(appid,)
            )

            if not peak_hour.empty:
                peak = peak_hour.iloc[0]
                st.caption(
                    f"Usually busiest at "
                    f"**{int(peak['typical_peak_hour_prague']):02d}:00** "
                    f"Prague time: the day's peak fell in that hour on "
                    f"{int(peak['days_with_that_peak_hour'])} of "
                    f"{int(peak['days_counted'])} days with hourly data. "
                    "The Trends page compares all games."
                )

            if latest_values_identical(hourly["current_players"]):
                st.warning(
                    "The latest three hourly counts are identical. The "
                    "source may be unchanged or cached; check the "
                    "Pipeline page before treating them as new.",
                    icon=":material/warning:",
                )

# ---- Reviews --------------------------------------------------------------

with reviews_tab:
    history = cached_read_sql(
        """
            SELECT period_start,
                   recommendations_up / NULLIF(recommendations_up
                       + recommendations_down, 0) * 100 AS positive_share,
                   recommendations_up + recommendations_down AS reviews,
                   is_partial
            FROM review_rollups
            WHERE appid = %s AND rollup_type = 'month'
            ORDER BY period_start
        """,
        params=(appid,)
    )

    if reviews.empty and history.empty:
        st.info("Reviews are collected for the tracked games only.")

    if not reviews.empty:
        with card(
            "Positive share: last 30 days vs lifetime",
            "Lifetime share from Steam's daily review summary; 30-day share "
            "from the review histogram. They count different review sets, "
            "so read the trend rather than the gap."
        ):
            show(line(
                with_missing_days(reviews),
                "observation_date",
                {
                    "positive_share_lifetime": "Lifetime",
                    "positive_share_30d": "Last 30 days",
                },
                height=280,
                y_format=".1f",
                y_suffix="%",
            ))

            if latest_values_identical(reviews["total_reviews"]):
                st.warning(
                    "The latest three daily review totals are identical; the "
                    "source may be unchanged or cached.",
                    icon=":material/warning:",
                )

    if not history.empty:
        volume, sentiment = st.columns(2, gap="medium")

        with volume:
            with card(
                "Reviews per month",
                "From Steam's review histogram, dated by the source; the "
                "current month is still filling."
            ):
                figure = go.Figure(go.Bar(
                    x=history["period_start"],
                    y=history["reviews"],
                    marker={"color": tokens().series[0]},
                    hovertemplate="%{x|%b %Y}: %{y:,.0f} reviews"
                                  "<extra></extra>",
                ))
                style(figure, height=260, legend=False)
                date_axis(figure, "month")
                figure.update_layout(bargap=0.15)
                figure.update_yaxes(**count_ticks(history["reviews"].max()))
                show(figure)

        with sentiment:
            with card(
                "Positive share per month",
                "Share of that month's reviews that recommend the game."
            ):
                show(line(
                    history,
                    "period_start",
                    {"positive_share": "Positive share"},
                    height=260,
                    y_format=".1f",
                    y_suffix="%",
                    dates="month",
                ))

# ---- Price ----------------------------------------------------------------

with price_tab:
    versions = cached_read_sql(
        """
            SELECT country_code, valid_from, valid_to, price_state, currency,
                   initial_price, final_price, discount_percent
            FROM game_price_history
            WHERE appid = %s
            ORDER BY country_code, valid_from, price_id
        """,
        params=(appid,)
    )

    if versions.empty:
        st.info("No price history yet.")
    else:
        country = versions["country_code"].iloc[0]
        country_versions = versions[versions["country_code"] == country]
        now_utc = pd.Timestamp.now(tz="UTC").tz_localize(None)
        steps = price_steps(country_versions, now_utc)

        with card(
            f"Price history (Store country '{country}')",
            "Each step starts when the daily check first saw the price. "
            "Gaps are periods without a price (free or unavailable)."
        ):
            if steps["price"].notna().any():
                currency = country_versions.loc[
                    country_versions["price_state"] == "priced", "currency"
                ].iloc[-1]
                figure = line(
                    steps,
                    "time",
                    {"price": f"Price ({currency})"},
                    height=260,
                    y_title=f"Price ({currency})",
                    y_format=",.2f",
                )
                figure.update_traces(line_shape="hv")
                show(figure)
            else:
                st.caption("No priced version yet.")

            st.dataframe(
                country_versions.drop(columns=["country_code"]),
                hide_index=True,
                width="stretch",
                column_config={
                    "valid_from": st.column_config.DatetimeColumn(
                        format=TIME_COLUMN),
                    "valid_to": st.column_config.DatetimeColumn(
                        format=TIME_COLUMN),
                    "initial_price": st.column_config.NumberColumn(
                        "Initial (cents)", format="%d"),
                    "final_price": st.column_config.NumberColumn(
                        "Final (cents)", format="%d"),
                    "discount_percent": st.column_config.NumberColumn(
                        "Discount", format="%d%%"),
                },
            )

# ---- Updates --------------------------------------------------------------

with updates_tab:
    if events.empty:
        st.info("No developer patch notes stored for this game.")
    else:
        with card(
            f"Patch notes ({len(events)})",
            "The developer's own Steam announcements tagged as patch notes, "
            "by publication time (Prague time)."
        ):
            shown = events.copy()
            shown["event_time"] = to_prague(shown["event_time"])
            st.dataframe(
                shown,
                hide_index=True,
                width="stretch",
                column_config={
                    "event_time": st.column_config.DatetimeColumn(
                        "Published", format=TIME_COLUMN),
                    "title": st.column_config.TextColumn("Title"),
                    "url": st.column_config.LinkColumn(
                        "Link", display_text="Open"),
                },
            )

# ---- About ----------------------------------------------------------------

with about_tab:
    if details.empty:
        st.info("Store details have not been fetched for this game yet.")
    else:
        row = details.iloc[0]
        genres = cached_read_sql(
            """
                SELECT genres.description FROM game_genres
                JOIN genres USING (genre_id) WHERE appid = %s
                ORDER BY genres.description
            """,
            params=(appid,)
        )
        tags = cached_read_sql(
            """
                SELECT tags.name AS tag, game_tags.votes FROM game_tags
                JOIN tags USING (tag_id) WHERE appid = %s
                ORDER BY game_tags.votes DESC LIMIT 15
            """,
            params=(appid,)
        )
        facts, tag_list = st.columns([1, 2], gap="medium")

        released = (
            day_text(row["release_date"]) if pd.notna(row["release_date"])
            else row["release_date_text"] or "unknown"
        )

        with facts:
            with card("Store facts"):
                st.markdown(
                    f"**Released:** {released}  \n"
                    f"**Metacritic:** {format_number(row['metacritic_score'])}"
                    f"  \n**Required age:** "
                    f"{format_number(row['required_age'])}  \n"
                    f"**Genres:** {', '.join(genres['description']) or 'none'}"
                )
                st.caption(
                    "Steam Store details, refreshed "
                    f"{format_prague_time(row['details_fetched_at'])}."
                )

        with tag_list:
            with card("Top user tags", "SteamSpy user tags by votes."):
                frozen_note(steamspy_frozen_note())

                if tags.empty:
                    st.caption("No tags yet.")
                else:
                    st.dataframe(
                        tags,
                        hide_index=True,
                        width="stretch",
                        column_config={
                            "votes": st.column_config.ProgressColumn(
                                "Votes",
                                format="%d",
                                min_value=0,
                                max_value=int(tags["votes"].max()),
                            ),
                        },
                    )

cache_note()
