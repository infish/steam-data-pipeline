import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pandas as pd
import streamlit as st
from streamlit.testing.v1 import AppTest

import dashboard_common
from dashboard_common import CURRENT_JOBS
from dashboard_motion import JOB_INFO, JOB_LETTERS
from dashboard_style import (
    JOB_EXPECTED_HOURS,
    JOB_SLOTS,
    JOB_SYMBOLS,
    STEAM_BLUE_CSS,
)
from jobs.registry import JOBS as PIPELINE_JOBS

NOW = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
MEASURED = datetime(2026, 12, 19, 16, 37)  # 17:37 in Prague.
JOBS = ("catalog_daily", "players_hourly", "player_counts_hourly",
        "refresh_hourly", "reviews_daily")
CHECK_COLUMNS = [
    "check_name", "target", "status", "observed_value", "threshold",
    "details", "run_id", "checked_at", "times_7d",
]


def healthy_runs():
    return pd.DataFrame({
        "run_id": [5, 4, 3, 2, 1],
        "job_name": list(JOBS),
        "status": ["SUCCESS"] * 5,
        "rows_loaded": [10] * 5,
        "started_at": [NOW - timedelta(minutes=12)] * 5,
        "finished_at": [NOW - timedelta(minutes=10)] * 5,
        "warning_message": [None] * 5,
    })


def checks(*rows):
    return pd.DataFrame(
        [
            (name, target, status, observed, threshold, None, 4,
             NOW - timedelta(minutes=10), 1)
            for name, target, status, observed, threshold in rows
        ],
        columns=CHECK_COLUMNS,
    )


FRESH = ("freshness", "steam_review_summary", "pass", "2.0 h",
         "newest success younger than 36 h")
OVERDUE = ("freshness", "steam_review_summary", "fail", "39.0 h",
           "newest success younger than 36 h")


def fake_read_sql(current_checks, games_tracked=1000, games_with_details=123,
                  weekly_movers=None):
    def read_sql(query, params=()):
        if "prior_peak" in query:
            if weekly_movers is None:
                return pd.DataFrame()
            return weekly_movers
        if "JOIN (\n            SELECT job_name, MAX(run_id)" in query:
            return healthy_runs()
        if "FROM data_quality_results AS results" in query \
                and "times_7d" in query:
            return current_checks
        if "AS games_tracked" in query:
            return pd.DataFrame({
                "games_tracked": [games_tracked],
                "games_with_details": [games_with_details],
                "players_now": [5000],
                "players_measured_at": [MEASURED],
            })
        if "check_name = 'freshness'" in query:
            return current_checks[
                current_checks["check_name"] == "freshness"
            ][["status"]]
        if "observations.player_rank" in query:
            return pd.DataFrame({
                "appid": [10, 20],
                "name": ["Game A", "Game B"],
                "current_players": [3000, 2000],
                "player_rank": [1, 2],
            })
        # Player runs and weekly moves: nothing yet.
        return pd.DataFrame()

    return read_sql


class OverviewTests(unittest.TestCase):
    def setUp(self):
        st.cache_data.clear()

    def run_page(self, current_checks, **kpis):
        # st.page_link needs the full multipage app; record the links
        # instead of drawing them.
        self.page_links = []
        self.switched_to = []

        def switch_page(page, query_params=None):
            self.switched_to.append((page, query_params))

        def page_link(page, label=None, **kwargs):
            self.page_links.append(label)

        with patch.object(dashboard_common, "read_sql",
                          fake_read_sql(current_checks, **kpis)), \
                patch.object(st, "page_link", page_link), \
                patch.object(st, "switch_page", switch_page):
            app = AppTest.from_file(
                "../src/dashboard_pages/0_Overview.py",
                default_timeout=30,
            )
            app.run()

        return app

    def test_event_art_is_credited_only_during_an_event(self):
        credit = "Event art: © Valve, via Steam"
        art = "https://shared.akamai.steamstatic.com/sale.jpg"
        event = {"name": "Winter Sale", "art_url": art,
                 "art_mobile_url": art}

        app = self.run_page(checks(FRESH))
        self.assertNotIn(credit, [c.value for c in app.caption])

        with patch.object(dashboard_common, "current_event",
                          return_value=event):
            app = self.run_page(checks(FRESH))

        self.assertEqual(len(app.exception), 0)
        self.assertIn(credit, [c.value for c in app.caption])

    def test_deep_blue_sits_behind_the_page(self):
        app = self.run_page(checks(FRESH))

        self.assertEqual(
            [h.proto.body for h in app.get("html")
             if ".stMain::before" in h.proto.body],
            [f"<style>{STEAM_BLUE_CSS}</style>"],
        )

    def test_all_healthy_shows_no_banner(self):
        app = self.run_page(checks(FRESH))

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(len(app.warning), 0)
        self.assertNotIn("See what needs attention", self.page_links)

    def test_overdue_source_is_named_in_the_banner(self):
        app = self.run_page(checks(OVERDUE))

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(
            [w.value for w in app.warning],
            ["Review summaries overdue. Other data is fresh."],
        )
        self.assertIn("See what needs attention", self.page_links)

    def test_snapshot_time_under_the_header_and_on_most_played(self):
        app = self.run_page(checks(FRESH))
        captions = [c.value for c in app.caption]

        self.assertIn("Latest player snapshot 19 Dec 2026, 17:37 CET",
                      captions)
        self.assertTrue(any(
            "Valve concurrent players, run of 19 Dec 2026, 17:37 CET (top 15)."
            in text
            for text in [m.value for m in app.markdown] + captions
        ))

    def test_store_details_share_of_catalog(self):
        app = self.run_page(checks(FRESH))
        details = [
            m for m in app.metric if m.label == "With Store details"
        ][0]

        self.assertEqual(details.value, "123")
        self.assertEqual(details.delta, "12.3% of the catalog")

    def test_empty_catalog_has_no_share(self):
        app = self.run_page(checks(FRESH), games_tracked=0,
                            games_with_details=0)
        details = [
            m for m in app.metric if m.label == "With Store details"
        ][0]

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(details.delta, "—")


    def test_biggest_moves_skips_games_below_2000_prior_peak(self):
        weekly = pd.DataFrame({
            "appid": [1, 2, 3],
            "name": ["Tiny game", "Big game", "Mid game"],
            "peak_players": [900, 30000, 2500],
            "prior_peak": [30, 25000, 2000],
            "peak_change_pct_wow": [2900.0, 20.0, 25.0],
            "observation_date": ["2026-12-18"] * 3,
        })
        app = self.run_page(checks(FRESH), weekly_movers=weekly)
        captions = [c.value for c in app.caption]

        self.assertEqual(len(app.exception), 0)
        self.assertIn(
            "Daily peak, UTC day 18 Dec 2026 vs a week earlier. Only games "
            "with a prior peak of at least 2,000 players. 2 games compared.",
            captions,
        )
        self.assertIn(
            "Blue: rose; red: fell. Games counted once a day are left out.",
            captions,
        )

    def test_biggest_moves_with_only_small_games_keeps_waiting_message(self):
        weekly = pd.DataFrame({
            "appid": [1],
            "name": ["Tiny game"],
            "peak_players": [900],
            "prior_peak": [30],
            "peak_change_pct_wow": [2900.0],
            "observation_date": ["2026-12-18"],
        })
        app = self.run_page(checks(FRESH), weekly_movers=weekly)

        self.assertEqual(len(app.exception), 0)
        self.assertTrue(any("eight days" in i.value for i in app.info))

    def test_most_played_has_exact_values(self):
        app = self.run_page(checks(FRESH))

        self.assertEqual([e.label for e in app.expander],
                         ["Show exact values"])
        table = app.dataframe[0].value
        self.assertEqual(list(table.columns), ["Rank", "Game", "Players"])
        self.assertEqual(table["Game"].tolist(), ["Game A", "Game B"])

    def test_biggest_moves_has_exact_values(self):
        weekly = pd.DataFrame({
            "appid": [2, 3],
            "name": ["Big game", "Mid game"],
            "peak_players": [30000, 2500],
            "prior_peak": [25000, 2000],
            "peak_change_pct_wow": [20.0, 25.0],
            "observation_date": ["2026-12-18"] * 2,
        })
        app = self.run_page(checks(FRESH), weekly_movers=weekly)

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(len(app.expander), 2)
        table = app.dataframe[1].value
        self.assertEqual(list(table.columns),
                         ["Game", "Peak", "Prior peak", "Change"])
        # Biggest rise first, biggest fall last.
        self.assertEqual(table["Game"].tolist(), ["Mid game", "Big game"])

    def test_both_cards_say_a_game_can_be_clicked(self):
        weekly = pd.DataFrame({
            "appid": [2, 3],
            "name": ["Big game", "Mid game"],
            "peak_players": [30000, 2500],
            "prior_peak": [25000, 2000],
            "peak_change_pct_wow": [20.0, 25.0],
            "observation_date": ["2026-12-18"] * 2,
        })
        app = self.run_page(checks(FRESH), weekly_movers=weekly)
        captions = [c.value for c in app.caption]

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(captions.count("Click a game to open its details."),
                         2)

    def test_charts_show_a_hand_pointer(self):
        app = self.run_page(checks(FRESH))

        self.assertTrue(any(
            "cursor: pointer" in element.proto.body
            for element in app.get("html")
        ))

    def test_every_current_job_has_a_bubble_a_color_and_a_deadline(self):
        for described in (CURRENT_JOBS, JOB_LETTERS, JOB_INFO, JOB_SLOTS,
                          JOB_EXPECTED_HOURS):
            self.assertEqual(set(described), set(PIPELINE_JOBS))

        self.assertEqual(len(set(JOB_LETTERS.values())), len(JOB_LETTERS))
        # Jobs that share a color differ in their marker.
        marks = {
            (JOB_SLOTS[job], JOB_SYMBOLS.get(job, "circle"))
            for job in PIPELINE_JOBS
        }
        self.assertEqual(len(marks), len(PIPELINE_JOBS))

    def test_the_player_snapshot_comes_from_players_hourly(self):
        # player_counts_hourly stores counts too, three minutes later.
        queries = []
        fake = fake_read_sql(checks(FRESH))

        def recording(query, params=()):
            queries.append(query)
            return fake(query, params)

        with patch(f"{__name__}.fake_read_sql",
                   lambda *args, **kwargs: recording):
            app = self.run_page(checks(FRESH))

        self.assertEqual(len(app.exception), 0)
        snapshots = [q for q in queries if "player_observations" in q]
        self.assertEqual(len(snapshots), 3)

        for query in snapshots:
            self.assertIn("job_name = 'players_hourly'", query)
            self.assertNotIn("run_id) FROM player_observations", query)

    def test_biggest_moves_uses_the_newest_completed_day(self):
        queries = []
        fake = fake_read_sql(checks(FRESH))

        def recording(query, params=()):
            queries.append(query)
            return fake(query, params)

        with patch(f"{__name__}.fake_read_sql",
                   lambda *args, **kwargs: recording):
            self.run_page(checks(FRESH))

        (movers,) = [q for q in queries if "prior_peak" in q]
        self.assertIn("WHERE observation_date < UTC_DATE()", movers)
        # Only full days: a single count is not a daily peak.
        self.assertIn("AND NOT trends.scheduled_only", movers)

    def test_players_right_now_says_which_games_it_covers(self):
        app = self.run_page(checks(FRESH))
        (players,) = [m for m in app.metric if m.label == "Players right now"]

        self.assertIn("top-100 and tracked games", players.help)

    def test_opening_overview_opens_no_game(self):
        app = self.run_page(checks(FRESH))

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(self.switched_to, [])


if __name__ == "__main__":
    unittest.main()
