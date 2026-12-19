import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pandas as pd
import streamlit as st
from streamlit.testing.v1 import AppTest

import dashboard_common

NOW = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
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


def fake_read_sql(current_checks):
    def read_sql(query, params=()):
        if "JOIN (\n            SELECT job_name, MAX(run_id)" in query:
            return healthy_runs()
        if "FROM data_quality_results AS results" in query \
                and "times_7d" in query:
            return current_checks
        if "window_5_min" in query and "GROUP BY source, window" in query:
            return pd.DataFrame(columns=["source", "window_5_min",
                                         "requests"])
        if "AS last_1" in query:
            return pd.DataFrame(columns=["source", "last_1", "last_7",
                                         "last_30"])
        # Run history, steps, staleness, duplicates: nothing yet.
        return pd.DataFrame()

    return read_sql


class PipelineAttentionTests(unittest.TestCase):
    def setUp(self):
        st.cache_data.clear()

    def run_page(self, current_checks):
        with patch.object(dashboard_common, "read_sql",
                          fake_read_sql(current_checks)):
            app = AppTest.from_file(
                "../src/dashboard_pages/3_Pipeline_health.py",
                default_timeout=30,
            )
            app.run()

        return app

    def test_all_healthy_says_nothing_needs_attention(self):
        app = self.run_page(checks(FRESH))

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(app.success[0].value, "Nothing needs attention.")
        texts = [m.value for m in app.markdown]
        self.assertFalse(any("Needs attention" in text for text in texts))

    def test_overdue_source_is_listed_first(self):
        app = self.run_page(checks(OVERDUE))

        self.assertEqual(len(app.exception), 0)
        self.assertNotIn("Nothing needs attention.",
                         [s.value for s in app.success])
        texts = [m.value for m in app.markdown]
        self.assertIn("**Needs attention**", texts)
        self.assertTrue(any("Review summaries overdue" in text
                            for text in texts))


if __name__ == "__main__":
    unittest.main()
