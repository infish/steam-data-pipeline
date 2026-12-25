"""Overview: what players are doing now, what moved, and where to go next."""

from datetime import datetime, timezone

import pandas as pd
import streamlit as st

from dashboard_common import (
    cache_note,
    cached_read_sql,
    current_check_results,
    current_event,
    day_text,
    format_number,
    format_prague_time,
    latest_runs,
)
from dashboard_data import (
    attention_headline,
    attention_items,
    catalog_share_text,
    chart_clicked_appid,
    MOVERS_MIN_PRIOR_PEAK,
    comparable_player_change,
    exact_values,
    table_clicked_appid,
    top_movers,
)
from dashboard_style import (
    EVENT_ART_CREDIT,
    as_text,
    card,
    compact,
    count_ticks,
    game_bars,
    is_late,
    event_badge,
    event_css,
    page_header,
    show,
    show_exact_values,
    tokens,
)


CLICK_HINT = "Click a game to open its details."


def open_game(appid):
    """Open a clicked game on Game detail, in the same tab."""
    if appid is not None:
        st.switch_page("dashboard_pages/1_Game_detail.py",
                       query_params={"appid": str(appid)})


def game_table(frame, columns, sort_by):
    """A card's exact values, plus each row's appid in the same order."""
    table = exact_values(frame, {**columns, "appid": "appid"}, sort_by=sort_by)
    return table.drop(columns="appid"), table["appid"]


event = current_event()
page_header(
    "Overview",
    "Who is playing what on Steam right now, what changed this week, and "
    "how fresh the data is.",
    backdrop=event_css(event, sharp=True),
)

if event is not None:
    st.markdown(event_badge(event))
    st.caption(EVENT_ART_CREDIT)

runs = latest_runs()

if runs.empty:
    st.info(
        "No pipeline runs yet. The first runs fill this page; to try it "
        "without the APIs, seed from the recorded responses with "
        "`python src/reprocess.py --seed-fixtures`."
    )
    st.stop()

headline = attention_headline(attention_items(
    runs,
    current_check_results(),
    is_late,
    datetime.now(timezone.utc).replace(tzinfo=None),
))

if headline is not None:
    st.warning(headline, icon=":material/warning:")
    st.page_link("dashboard_pages/3_Pipeline_health.py",
                 label="See what needs attention",
                 icon=":material/arrow_forward:")

kpis = cached_read_sql("""
    WITH latest_run AS (
        SELECT MAX(run_id) AS run_id FROM pipeline_runs
        WHERE job_name = 'players_hourly' AND status = 'SUCCESS'
    )
    SELECT
        (SELECT COUNT(*) FROM games) AS games_tracked,
        (SELECT COUNT(*) FROM game_details) AS games_with_details,
        (SELECT SUM(current_players) FROM player_observations
         WHERE run_id = (SELECT run_id FROM latest_run))
            AS players_now,
        (SELECT MAX(COALESCE(source_measured_at, collected_at))
         FROM player_observations
         WHERE run_id = (SELECT run_id FROM latest_run))
            AS players_measured_at
""").iloc[0]
snapshot_time = (
    format_prague_time(kpis["players_measured_at"])
    if pd.notna(kpis["players_measured_at"]) else "—"
)
st.caption(f"Latest player snapshot {snapshot_time}")

player_runs = cached_read_sql("""
    SELECT observations.run_id, observations.appid,
           observations.current_players,
           COALESCE(observations.source_measured_at,
                    observations.collected_at) AS measured_at
    FROM player_observations AS observations
    JOIN (
        SELECT run_id FROM pipeline_runs
        WHERE job_name = 'players_hourly' AND status = 'SUCCESS'
        ORDER BY run_id DESC LIMIT 2
    ) AS latest_two
        ON latest_two.run_id = observations.run_id
""")
freshness = cached_read_sql("""
    SELECT results.status
    FROM data_quality_results AS results
    JOIN (
        SELECT target, MAX(result_id) AS result_id
        FROM data_quality_results
        WHERE check_name = 'freshness'
        GROUP BY target
    ) AS latest
        ON latest.result_id = results.result_id
""")

players, games, details, sources = st.columns(4)
delta = None
compared_note = ""

if not player_runs.empty:
    player_runs["measured_at"] = pd.to_datetime(player_runs["measured_at"])
    latest_run_id = player_runs["run_id"].max()
    change, compared = comparable_player_change(
        player_runs[player_runs["run_id"] == latest_run_id],
        player_runs[player_runs["run_id"] != latest_run_id],
    )

    if change is not None:
        delta = f"{change:+,} vs previous hour"
        compared_note = (
            f" Change compares the {compared} games in both runs."
        )

players.metric(
    "Players right now",
    compact(kpis["players_now"]),
    delta=delta,
    border=True,
    help=(
        f"{format_number(kpis['players_now'])} players: the sum of Valve's "
        "current-player counts for the top-100 and tracked games in the "
        "latest hourly run, not every game in the catalog, measured at "
        f"{format_prague_time(kpis['players_measured_at'])}."
        f"{compared_note}"
    ),
)
games.metric(
    "Games in catalog",
    format_number(kpis["games_tracked"]),
    border=True,
    help="SteamSpy's frozen list, tracked games, and every game that has "
         "appeared in Valve's top-100 or most-played charts.",
)
details.metric(
    "With Store details",
    format_number(kpis["games_with_details"]),
    delta=catalog_share_text(kpis["games_with_details"],
                             kpis["games_tracked"]),
    delta_color="off",
    delta_arrow="off",
    border=True,
    help="About 120 games' Steam Store details are refreshed per day.",
)
sources.metric(
    "Sources fresh",
    f"{(freshness['status'] == 'pass').sum()} / {len(freshness)}"
    if not freshness.empty else "N/A",
    border=True,
    help=(
        "Sources whose newest successful response is within 1.5 times the "
        "expected interval. Details on the Pipeline page."
    ),
)

left, right = st.columns(2, gap="medium")

with left:
    with card(
        "Most played right now",
        f"Valve concurrent players, run of {snapshot_time} (top 15)."
    ):
        current = cached_read_sql("""
            SELECT games.appid, games.name, observations.current_players,
                   observations.player_rank
            FROM player_observations AS observations
            JOIN games ON games.appid = observations.appid
            WHERE observations.run_id = (
                SELECT MAX(run_id) FROM pipeline_runs
                WHERE job_name = 'players_hourly' AND status = 'SUCCESS'
            )
            ORDER BY observations.current_players DESC
            LIMIT 15
        """)

        if current.empty:
            st.info("No player data yet.")
        else:
            st.caption(CLICK_HINT)
            figure = game_bars(
                current,
                "current_players",
                "name",
                "appid",
                hovertemplate=(
                    "<b>%{y}</b><br>%{x:,.0f} players"
                    "<br>rank %{customdata[0]}"
                ),
                customdata_columns=("player_rank",),
                x_title="Current players",
            )
            figure.update_xaxes(
                **{**count_ticks(current["current_players"].max()),
                   "nticks": 4},
                row=1, col=2,
            )
            open_game(chart_clicked_appid(
                show(figure, key="most_played_chart")
            ))
            table, appids = game_table(
                current,
                {"player_rank": "Rank", "name": "Game",
                 "current_players": "Players"},
                sort_by="current_players",
            )
            open_game(table_clicked_appid(show_exact_values(
                table,
                column_config={
                    "Rank": st.column_config.NumberColumn(format="%d"),
                    "Players": st.column_config.NumberColumn(
                        format="localized"),
                },
                key="most_played_table",
            ), appids))

with right:
    with card(
        "Biggest moves this week",
        "Daily peak players compared with the same day a week earlier."
    ):
        movers = cached_read_sql("""
            SELECT trends.appid, trends.name, trends.peak_players,
                   previous.peak_players AS prior_peak,
                   trends.peak_change_pct_wow, trends.observation_date
            FROM mart_player_trends AS trends
            LEFT JOIN mart_player_trends AS previous
              ON previous.appid = trends.appid
             AND previous.observation_date
                 = trends.observation_date - INTERVAL 7 DAY
            WHERE trends.observation_date = (
                -- Today is not a full day yet, so it has no change.
                SELECT MAX(observation_date) FROM mart_player_trends
                WHERE observation_date < UTC_DATE()
            )
              AND trends.peak_change_pct_wow IS NOT NULL
              -- A single count is not a daily peak: only full days here.
              AND NOT trends.scheduled_only
        """)
        compared = 0
        if not movers.empty:
            movers, compared = top_movers(movers)

        if movers.empty:
            st.info(
                "Week-over-week changes appear after eight days of hourly "
                "collection."
            )
        else:
            t = tokens()
            figure = game_bars(
                movers.assign(change_text=as_text(
                    movers["peak_change_pct_wow"], "{:+.1f}%")),
                "peak_change_pct_wow",
                "name",
                "appid",
                hovertemplate=(
                    "<b>%{y}</b><br>%{customdata[0]} vs a week earlier"
                    "<br>daily peak %{customdata[1]:,.0f}"
                ),
                colors=[
                    t.rise if value >= 0 else t.fall
                    for value in movers.sort_values(
                        "peak_change_pct_wow")["peak_change_pct_wow"]
                ],
                customdata_columns=("change_text", "peak_players"),
                x_title="Daily peak change",
            )
            figure.update_xaxes(zeroline=True, zerolinecolor=t.axis,
                                ticksuffix="%", row=1, col=2)
            st.caption(CLICK_HINT)
            open_game(chart_clicked_appid(
                show(figure, key="biggest_moves_chart")
            ))
            table, appids = game_table(
                movers,
                # Short headers so all four fit the half-width card; the
                # caption below names the UTC day.
                {"name": "Game", "peak_players": "Peak",
                 "prior_peak": "Prior peak",
                 "peak_change_pct_wow": "Change"},
                sort_by="peak_change_pct_wow",
            )
            open_game(table_clicked_appid(show_exact_values(
                table,
                column_config={
                    "Peak": st.column_config.NumberColumn(
                        format="localized"),
                    "Prior peak": st.column_config.NumberColumn(
                        format="localized"),
                    "Change": st.column_config.NumberColumn(
                        format="%+.1f%%"),
                },
                key="biggest_moves_table",
            ), appids))
            st.caption(
                f"Daily peak, UTC day "
                f"{day_text(movers['observation_date'].max())} vs "
                "a week earlier. Only games with a prior peak of at least "
                f"{MOVERS_MIN_PRIOR_PEAK:,} players. {compared:,} games "
                "compared."
            )
            st.caption(
                "Blue: rose; red: fell. Games counted once a day are left "
                "out."
            )

st.markdown("#### Explore further")
links = st.columns(5)

with links[0]:
    st.page_link("dashboard_pages/1_Game_detail.py",
                 label="Game detail", icon=":material/sports_esports:")
    st.caption("One game's players, reviews, price and updates.")

with links[1]:
    st.page_link("dashboard_pages/2_Market_explorer.py",
                 label="Market explorer", icon=":material/category:")
    st.caption("Genres, tags, release years, free versus paid.")

with links[2]:
    st.page_link("dashboard_pages/5_Trends.py",
                 label="Trends", icon=":material/trending_up:")
    st.caption("When Steam is busy, chart climbers, sales, review mood.")

with links[3]:
    st.page_link("dashboard_pages/3_Pipeline_health.py",
                 label="Pipeline", icon=":material/monitor_heart:")
    st.caption("Runs, freshness, data-quality checks, request budget.")

with links[4]:
    st.page_link("dashboard_pages/4_SQL_explorer.py",
                 label="Explorer", icon=":material/database:")
    st.caption("Browse tables and marts, run example queries.")

cache_note()
