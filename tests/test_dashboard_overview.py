import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pandas as pd
import streamlit as st
from streamlit.testing.v1 import AppTest

import dashboard_common

NOW = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
MEASURED = datetime(2026, 12, 19, 16, 37)  # 17:37 in Prague.
JOBS = ("catalog_daily", "players_hourly", "refresh_hourly", "reviews_daily")
CHECK_COLUMNS = [
    "check_name", "target", "status", "observed_value", "threshold",
    "details", "run_id", "checked_at", "times_7d",
]


def healthy_runs():
    return pd.DataFrame({
        "run_id": [4, 3, 2, 1],
        "job_name": list(JOBS),
        "status": ["SUCCESS"] * 4,
        "rows_loaded": [10] * 4,
        "started_at": [NOW - timedelta(minutes=12)] * 4,
        "finished_at": [NOW - timedelta(minutes=10)] * 4,
        "warning_message": [None] * 4,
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


def fake_read_sql(current_checks, games_tracked=1000, games_with_details=123):
    def read_sql(query, params=()):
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

        def page_link(page, label=None, **kwargs):
            self.page_links.append(label)

        with patch.object(dashboard_common, "read_sql",
                          fake_read_sql(current_checks, **kpis)), \
                patch.object(st, "page_link", page_link):
            app = AppTest.from_file(
                "../src/dashboard_pages/0_Overview.py",
                default_timeout=30,
            )
            app.run()

        return app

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

        self.assertIn("Latest player snapshot 2026-12-19 17:37 CET",
                      captions)
        self.assertTrue(any(
            "Valve concurrent players, run of 2026-12-19 17:37 CET (top 15)."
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


if __name__ == "__main__":
    unittest.main()
