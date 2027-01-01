"""Trends: when Steam is busy, who climbs the charts, sales, review mood and
what updates did to player numbers."""

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard_common import (
    cache_note,
    cached_read_sql,
    current_event,
    day_text,
    to_prague,
)
from dashboard_data import (
    WEEKDAYS,
    exact_values,
    rank_moves,
    review_mood,
    updates_by_game,
    weekly_pattern,
)
from dashboard_style import (
    DATE_COLUMN,
    as_text,
    card,
    compact,
    date_axis,
    diverging_hbar,
    event_css,
    hour_axis,
    line,
    page_header,
    show,
    show_exact_values,
    style,
    tokens,
    update_bars,
)


page_header(
    "Trends",
    "When Steam is busiest, which games climb the charts, how many are on "
    "sale, whose reviews are turning, and what updates did to player "
    "numbers.",
    backdrop=event_css(current_event()),
)

# One hue from the dark surface to bright orange: more players, brighter.
SEQUENTIAL = [
    [0.0, "#2b1a0c"], [0.35, "#7a3f0e"], [0.7, "#dd7516"], [1.0, "#ffb066"],
]
# Leaderboard and review lists: the biggest moves either way.
MOVES_SHOWN = 10

activity_tab, charts_tab, sales_tab, reviews_tab, updates_tab = st.tabs([
    ":material/schedule: Steam activity",
    ":material/leaderboard: Top 100",
    ":material/sell: Sales",
    ":material/reviews: Review mood",
    ":material/update: Updates",
])

# ---- Steam activity ---------------------------------------------------------

with activity_tab:
    # The top-100 chart is the same 100 games' worth of players every hour,
    # so its sum is comparable across hours; runs where the chart failed
    # (only direct lookups) are left out.
    totals = cached_read_sql("""
        SELECT run_id,
               MAX(COALESCE(source_measured_at, collected_at)) AS measured_at,
               SUM(current_players) AS players,
               COUNT(*) AS games
        FROM player_observations
        WHERE source = 'top100'
          AND collected_at >= UTC_TIMESTAMP() - INTERVAL 90 DAY
        GROUP BY run_id
        HAVING COUNT(*) >= 90
        ORDER BY run_id
    """)

    if totals.empty:
        st.info("Steam activity appears after the first hourly runs.")
    else:
        totals["measured_at"] = to_prague(totals["measured_at"])
        latest = totals["measured_at"].max()
        last_week = totals[totals["measured_at"] > latest - pd.Timedelta(7, unit="D")]
        busiest = last_week.loc[last_week["players"].idxmax()]
        quietest = last_week.loc[last_week["players"].idxmin()]
        pattern = weekly_pattern(totals)
        days_covered = (latest - totals["measured_at"].min()).days + 1

        peak, low, swing = st.columns(3)
        peak.metric(
            "Busiest hour this week",
            compact(busiest["players"]),
            border=True,
            help=f"{busiest['measured_at']:%a} "
                 f"{day_text(busiest['measured_at'])}, "
                 f"{busiest['measured_at']:%H:%M} Prague time: "
                 f"{busiest['players']:,.0f} players in the top-100 games.",
        )
        low.metric(
            "Quietest hour this week",
            compact(quietest["players"]),
            border=True,
            help=f"{quietest['measured_at']:%a} "
                 f"{day_text(quietest['measured_at'])}, "
                 f"{quietest['measured_at']:%H:%M} Prague time.",
        )
        swing.metric(
            "Daily swing",
            f"{busiest['players'] / quietest['players']:.1f}×",
            border=True,
            help="The week's busiest hour against its quietest.",
        )

        with card(
            "Players in the top-100 games, last 14 days",
            "The sum of Valve's current players for the 100 most played "
            "games each hour (Prague time). Not all of Steam: other games "
            "are counted separately."
        ):
            recent = totals[
                totals["measured_at"] > latest - pd.Timedelta(14, unit="D")
            ]
            figure = line(
                recent, "measured_at", {"players": "Players"},
                height=300, dates="time",
            )
            show(figure)

        with card(
            "A typical week",
            f"Average players in the top-100 games by weekday and hour, "
            f"Prague time, over the last {days_covered} days. Brighter is "
            "busier."
        ):
            t = tokens()
            figure = go.Figure(go.Heatmap(
                z=pattern.values,
                x=[f"{hour:02d}" for hour in pattern.columns],
                y=list(WEEKDAYS),
                colorscale=SEQUENTIAL,
                xgap=2,
                ygap=2,
                hoverongaps=False,
                # The caption explains the colors; a scale would take a
                # quarter of a phone's width.
                showscale=False,
                hovertemplate="%{y} %{x}:00<br>%{z:,.0f} players on "
                              "average<extra></extra>",
            ))
            style(figure, height=320, legend=False, x_title="Hour (Prague)")
            figure.update_yaxes(autorange="reversed", showgrid=False)
            figure.update_xaxes(showgrid=False, showline=False)
            hour_axis(figure)
            show(figure)
            busiest_slot = pattern.stack().idxmax()
            quietest_slot = pattern.stack().idxmin()
            st.caption(
                f"Busiest on average: {WEEKDAYS[busiest_slot[0]]} "
                f"{busiest_slot[1]:02d}:00; quietest: "
                f"{WEEKDAYS[quietest_slot[0]]} {quietest_slot[1]:02d}:00."
            )

    peak_hours = cached_read_sql("""
        SELECT typical_peak_hour_prague AS hour, COUNT(*) AS games
        FROM mart_player_peak_hours
        GROUP BY typical_peak_hour_prague
    """)

    if not peak_hours.empty:
        with card(
            "When each game peaks",
            "Games by the hour their daily peak usually falls in, Prague "
            "time (days with at least 12 hourly counts; mart_player_peak_"
            "hours). A peak in the European morning usually means a player "
            "base in Asia or the Americas."
        ):
            hours = (
                peak_hours.set_index("hour")["games"]
                .reindex(range(24), fill_value=0)
            )
            figure = go.Figure(go.Bar(
                x=[f"{hour:02d}" for hour in hours.index],
                y=hours.values,
                marker={"color": tokens().series[0]},
                hovertemplate="%{y} games peak at %{x}:00<extra></extra>",
            ))
            style(figure, height=260, legend=False, x_title="Hour (Prague)")
            hour_axis(figure)
            figure.update_yaxes(tickformat=",d")
            show(figure)

# ---- Top 100 ----------------------------------------------------------------

with charts_tab:
    board = cached_read_sql("""
        SELECT board.appid, COALESCE(games.name, CONCAT('App ', board.appid))
                   AS name,
               board.player_rank, board.last_week_rank, board.peak_players,
               board.rollup_date
        FROM most_played_daily AS board
        LEFT JOIN games ON games.appid = board.appid
        WHERE board.rollup_date = (SELECT MAX(rollup_date)
                                   FROM most_played_daily)
    """)

    if board.empty:
        st.info("The daily most-played chart appears after the first "
                "hourly run.")
    else:
        moved, newcomers = rank_moves(board)
        day = pd.Timestamp(board["rollup_date"].max())
        first_day = pd.Timestamp(cached_read_sql(
            "SELECT MIN(rollup_date) AS day FROM most_played_daily"
        ).iloc[0]["day"])
        stayers = cached_read_sql("""
            SELECT COUNT(*) AS games FROM (
                SELECT appid FROM most_played_daily
                GROUP BY appid
                HAVING COUNT(*) = (SELECT COUNT(DISTINCT rollup_date)
                                   FROM most_played_daily)
            ) AS always
        """).iloc[0]["games"]

        new_count, moved_count, always = st.columns(3)
        new_count.metric(
            "New this week", f"{len(newcomers)}", border=True,
            help="Games in the top 100 that were outside it a week earlier.",
        )
        moved_count.metric(
            "Changed place", f"{len(moved)}", border=True,
            help="Games whose rank differs from a week earlier.",
        )
        always.metric(
            "Never left", f"{int(stayers)}", border=True,
            help=f"Games in the top 100 on every day since "
                 f"{day_text(first_day)}, when daily charts were first "
                 "recorded.",
        )

        left, right = st.columns(2, gap="medium")

        with left:
            with card(
                "Biggest climbers and fallers",
                f"Valve's top 100 by daily peak players, {day_text(day)} "
                "(UTC day), against a week earlier. Blue: climbed; red: "
                "fell."
            ):
                if moved.empty:
                    st.info("No rank changes on this day.")
                else:
                    shown = moved.reindex(
                        moved["places_moved"].abs()
                        .sort_values(ascending=False).index
                    ).head(MOVES_SHOWN)
                    show(diverging_hbar(
                        shown, "places_moved", "name",
                        hovertemplate="<b>%{y}</b><br>%{x:+d} places: "
                                      "#%{customdata[0]} → "
                                      "#%{customdata[1]}",
                        customdata_columns=("last_week_rank", "player_rank"),
                        suffix="", decimals=0,
                    ))

        with right:
            with card(
                "New in the top 100",
                "Outside the top 100 a week earlier, by today's rank."
            ):
                if newcomers.empty:
                    st.info("No newcomers this week.")
                else:
                    st.dataframe(
                        newcomers.sort_values("player_rank")[
                            ["player_rank", "name", "last_week_rank",
                             "peak_players"]
                        ],
                        hide_index=True,
                        width="stretch",
                        column_config={
                            "player_rank": "Rank",
                            "name": "Game",
                            "last_week_rank": st.column_config.NumberColumn(
                                "A week ago", format="%d"),
                            "peak_players": st.column_config.NumberColumn(
                                "Daily peak", format="localized"),
                        },
                    )

# ---- Sales ------------------------------------------------------------------

with sales_tab:
    # A game counts as on sale on a UTC day when the price version valid at
    # the end of that day has a discount. Prices are checked once a day.
    sales = cached_read_sql("""
        WITH RECURSIVE days AS (
            SELECT DATE(MIN(valid_from)) AS day
            FROM game_price_history WHERE country_code = 'us'
            UNION ALL
            SELECT day + INTERVAL 1 DAY FROM days
            WHERE day < UTC_DATE() - INTERVAL 1 DAY
        )
        SELECT days.day,
               COUNT(prices.appid) AS priced,
               COALESCE(SUM(prices.discount_percent > 0), 0) AS on_sale,
               AVG(NULLIF(prices.discount_percent, 0)) AS avg_discount
        FROM days
        LEFT JOIN game_price_history AS prices
            ON prices.country_code = 'us'
           AND prices.price_state = 'priced'
           AND prices.valid_from < days.day + INTERVAL 1 DAY
           AND (prices.valid_to IS NULL
                OR prices.valid_to >= days.day + INTERVAL 1 DAY)
        GROUP BY days.day
        ORDER BY days.day
    """)

    if sales.empty or not sales["priced"].any():
        st.info("Sales appear after the first daily price checks.")
    else:
        sales["share"] = sales["on_sale"] / sales["priced"] * 100
        last_day = sales.iloc[-1]
        close = f"At the {day_text(last_day['day'])} close (UTC)"

        now, deepest_day, discount = st.columns(3)
        now.metric(
            "On sale at last close", f"{int(last_day['on_sale']):,}",
            border=True,
            delta=f"{last_day['share']:.0f}% of priced games",
            delta_color="off",
            help=f"{close}, US Store: {last_day['share']:.0f}% of the "
                 f"{int(last_day['priced']):,} priced catalog games were on "
                 "sale. Prices are checked once a day.",
        )
        top_day = sales.loc[sales["share"].idxmax()]
        deepest_day.metric(
            "Biggest sale day", f"{top_day['share']:.0f}%", border=True,
            help=f"{day_text(top_day['day'])}: "
                 f"{int(top_day['on_sale']):,} of {int(top_day['priced']):,} "
                 "priced games on sale, the most since price history began.",
        )
        discount.metric(
            "Average discount at last close",
            f"{last_day['avg_discount']:.0f}%"
            if pd.notna(last_day["avg_discount"]) else "N/A",
            border=True,
            help=f"{close}, US Store: mean discount of the games on sale.",
        )

        with card(
            "Share of games on sale per day",
            "Priced catalog games with a discount at the end of each UTC "
            "day, US Store (daily price checks; game_price_history). A share, "
            "because the catalog grows as games reach Valve's charts. "
            "Steam's big sales show as spikes."
        ):
            sales["day"] = pd.to_datetime(sales["day"])
            figure = go.Figure(go.Bar(
                x=sales["day"],
                y=sales["share"],
                marker={"color": tokens().series[0]},
                customdata=sales[["on_sale", "priced", "avg_discount"]],
                hovertemplate="%{x|%a %-d %b %Y}<br>%{y:.0f}% on sale: "
                              "%{customdata[0]:,} of %{customdata[1]:,} "
                              "priced games<br>average discount "
                              "%{customdata[2]:.0f}%<extra></extra>",
            ))
            style(figure, height=300, legend=False)
            date_axis(figure)
            figure.update_yaxes(ticksuffix="%", rangemode="tozero")
            show(figure)
            show_exact_values(
                exact_values(
                    sales,
                    {"day": "UTC day", "on_sale": "On sale",
                     "priced": "Priced", "share": "Share"},
                    sort_by="day",
                    limit=14,
                ),
                column_config={
                    "UTC day": st.column_config.DateColumn(
                        format=DATE_COLUMN),
                    "On sale": st.column_config.NumberColumn(
                        format="localized"),
                    "Priced": st.column_config.NumberColumn(
                        format="localized"),
                    "Share": st.column_config.NumberColumn(format="%.1f%%"),
                },
            )

        deals = cached_read_sql("""
            SELECT games.name, prices.discount_percent,
                   prices.final_price / 100 AS price,
                   prices.initial_price / 100 AS full_price,
                   prices.valid_from
            FROM game_price_history AS prices
            JOIN games ON games.appid = prices.appid
            WHERE prices.is_current AND prices.country_code = 'us'
              AND prices.price_state = 'priced'
              AND prices.discount_percent > 0
              AND prices.currency = 'USD'
            ORDER BY prices.discount_percent DESC, prices.initial_price DESC
            LIMIT 15
        """)

        if not deals.empty:
            # The day the daily price check first saw this discount.
            deals["since"] = pd.to_datetime(deals.pop("valid_from")).dt.date

            with card(
                "Deepest discounts at last price check",
                "US Store, in US dollars. Since: the UTC day the daily price "
                "check first saw this price.",
            ):
                st.dataframe(
                    deals,
                    hide_index=True,
                    width="stretch",
                    column_config={
                        "name": "Game",
                        "discount_percent": st.column_config.NumberColumn(
                            "Discount", format="%d%%"),
                        "price": st.column_config.NumberColumn(
                            "Price", format="$%.2f"),
                        "full_price": st.column_config.NumberColumn(
                            "Full price", format="$%.2f"),
                        "since": st.column_config.DateColumn(
                            "Since", format=DATE_COLUMN),
                    },
                )

# ---- Review mood --------------------------------------------------------------

with reviews_tab:
    # Each game's newest summary against its newest one at least 28 days
    # older (one index read per game).
    changes = cached_read_sql("""
        WITH latest AS (
            SELECT appid, MAX(collected_at) AS collected_at
            FROM review_observations
            GROUP BY appid
        )
        SELECT games.name,
               now.positive_reviews AS positive_now,
               now.total_reviews AS total_now,
               earlier.positive_reviews AS positive_then,
               earlier.total_reviews AS total_then,
               DATEDIFF(now.collected_at, earlier.collected_at) AS days
        FROM latest
        JOIN review_observations AS now
            ON now.appid = latest.appid
           AND now.collected_at = latest.collected_at
        JOIN review_observations AS earlier
            ON earlier.observation_id = (
                SELECT older.observation_id
                FROM review_observations AS older
                WHERE older.appid = latest.appid
                  AND older.collected_at
                      <= latest.collected_at - INTERVAL 28 DAY
                ORDER BY older.collected_at DESC
                LIMIT 1
            )
        JOIN games ON games.appid = latest.appid
    """)
    mood = review_mood(changes) if not changes.empty else changes

    if mood.empty:
        st.info("Review mood appears once games have four weeks of daily "
                "review summaries.")
    else:
        warming = mood[mood["mood_points"] > 0]
        cooling = mood[mood["mood_points"] < 0]

        compared, warmer, cooler = st.columns(3)
        compared.metric(
            "Games compared", f"{len(mood):,}", border=True,
            help="Games with at least 100 new reviews in about four weeks.",
        )
        warmer.metric(
            "Reviewed more kindly", f"{len(warming):,}", border=True,
            help="Recent reviews more positive than the game's lifetime "
                 "share.",
        )
        cooler.metric(
            "Reviewed more harshly", f"{len(cooling):,}", border=True,
            help="Recent reviews less positive than the game's lifetime "
                 "share.",
        )

        with card(
            "Biggest mood swings",
            "The positive share of the reviews written in about the last "
            "four weeks, against the game's lifetime share, in percentage "
            "points. Blue: kinder lately; red: harsher. Games with at least "
            "100 new reviews."
        ):
            shown = mood.reindex(
                mood["mood_points"].abs().sort_values(ascending=False).index
            ).head(2 * MOVES_SHOWN)
            show(diverging_hbar(
                shown.assign(mood_text=as_text(shown["mood_points"],
                                               "{:+.1f}")),
                "mood_points", "name",
                hovertemplate="<b>%{y}</b><br>%{customdata[3]} points<br>"
                              "recent %{customdata[0]:.0f}% positive of "
                              "%{customdata[1]:,} new reviews<br>lifetime "
                              "%{customdata[2]:.0f}%",
                customdata_columns=("recent_share", "new_reviews",
                                    "lifetime_share", "mood_text"),
                suffix="",
            ))

# ---- Updates ----------------------------------------------------------------

with updates_tab:
    # Every post of the 90 days and the week before, also those without
    # enough data: they still tell which updates came close together.
    updates = cached_read_sql("""
        SELECT appid, name, title, event_time, avg_players_7d_before,
               avg_players_7d_after, change_pct,
               change_pct IS NOT NULL
               AND days_before >= 5 AND days_after >= 5
               AND avg_players_7d_before >= 200
               AND event_time >= UTC_TIMESTAMP() - INTERVAL 90 DAY
                   AS has_data
        FROM mart_event_impact
        WHERE event_time >= UTC_TIMESTAMP() - INTERVAL 98 DAY
    """)

    if not updates.empty:
        updates = updates_by_game(updates)

    if updates.empty:
        st.info(
            "Update effects appear a week after a developer's patch notes, "
            "for games with daily player data on both sides."
        )
    else:
        with card(
            "Players after each update",
            "One bar is one update, newest first under each game: average "
            "daily players in the 7 days after the developer's patch notes, "
            "against the 7 days before. Blue: more players; red: fewer. A "
            "hollow bar has another update of the same game within 7 days, "
            "so the change can't be tied to one of them. Sales, seasons and "
            "news move players too. Last 90 days, tracked games "
            "(STEAM_TRACKED_APPIDS) with at least 200 players before "
            "(mart_event_impact)."
        ):
            show(update_bars(
                updates.assign(
                    day=updates["event_time"].map(day_text),
                    change_text=as_text(updates["change_pct"], "{:+.1f}%"),
                ),
                hovertemplate="<b>%{customdata[0]} · %{customdata[1]}</b><br>"
                              "%{customdata[2]}<br>%{customdata[5]}: "
                              "%{customdata[3]:,.0f} → %{customdata[4]:,.0f} "
                              "players a day",
                customdata_columns=("name", "day", "title",
                                    "avg_players_7d_before",
                                    "avg_players_7d_after", "change_text"),
            ))

cache_note()
