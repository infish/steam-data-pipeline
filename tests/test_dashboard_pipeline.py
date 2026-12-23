import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pandas as pd
import streamlit as st
from streamlit.testing.v1 import AppTest

import dashboard_common
from dashboard_style import STEAM_BLUE_CSS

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


ERROR = "1406 (22001): Data too long for column 'developer' at row 1428"


def failed_catalog_runs():
    runs = healthy_runs()
    runs["error_message"] = None
    runs["failed_step"] = None
    runs.loc[0, ["job_name", "status", "error_message", "failed_step"]] = [
        "catalog_daily", "FAILED", ERROR, "load_games",
    ]
    runs.loc[3, "job_name"] = "reviews_daily"
    runs.loc[0, "run_id"] = 3311
    return runs


def failed_steps():
    rows = [
        (0, "setup", None, "ok"),
        (1, "job", None, "failed"),
        (2, "fetch_catalog", "job", "ok"),
        (3, "load_games", "job", "failed"),
        (4, "finish", None, "ok"),
    ]
    return pd.DataFrame({
        "run_id": [3311] * len(rows),
        "position": [row[0] for row in rows],
        "step": [row[1] for row in rows],
        "parent_step": [row[2] for row in rows],
        "status": [row[3] for row in rows],
        "started_at": [NOW - timedelta(minutes=12)] * len(rows),
        "duration_ms": [1000] * len(rows),
        "wait_ms": [0] * len(rows),
        "requests": [0] * len(rows),
        "rows_affected": [None] * len(rows),
        "error_message": [ERROR] * len(rows),
    })


def fake_read_sql(current_checks, runs=None, steps=None):
    def read_sql(query, params=()):
        if "JOIN (\n            SELECT job_name, MAX(run_id)" in query:
            return healthy_runs() if runs is None else runs
        if "steps.wait_ms" in query and steps is not None:
            return steps
        if "AS collect_s" in query and steps is not None:
            return pd.DataFrame({
                "run_id": [3311], "started_at": [NOW],
                "collect_s": [3.0], "marts_s": [1.0], "checks_s": [1.0],
            })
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

    def run_page(self, current_checks, runs=None, steps=None):
        with patch.object(dashboard_common, "read_sql",
                          fake_read_sql(current_checks, runs, steps)):
            app = AppTest.from_file(
                "../src/dashboard_pages/3_Pipeline_health.py",
                default_timeout=30,
            )
            app.run()

        return app

    def test_deep_blue_sits_behind_the_page(self):
        app = self.run_page(checks(FRESH))

        self.assertEqual(
            [h.proto.body for h in app.get("html")
             if ".stMain::before" in h.proto.body],
            [f"<style>{STEAM_BLUE_CSS}</style>"],
        )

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

    def test_failed_run_shows_step_and_error_in_alert(self):
        app = self.run_page(checks(FRESH), failed_catalog_runs())

        self.assertEqual(len(app.exception), 0)
        captions = [c.value for c in app.caption]
        self.assertTrue(any(
            "Run 3311 failed at `load_games`" in text and ERROR in text
            for text in captions
        ), captions)

    def test_failed_step_gets_red_box_with_full_error(self):
        app = self.run_page(checks(FRESH), failed_catalog_runs(),
                            failed_steps())

        self.assertEqual(len(app.exception), 0, app.exception)
        errors = [e.value for e in app.error]
        self.assertTrue(any(
            "load_games" in text and "3311" in text and ERROR in text
            for text in errors
        ), errors)

    def test_successful_run_has_no_red_box(self):
        steps = failed_steps()
        steps["status"] = "ok"
        steps["error_message"] = None
        app = self.run_page(checks(FRESH), steps=steps)

        self.assertEqual(len(app.exception), 0, app.exception)
        self.assertEqual(len(app.error), 0)


if __name__ == "__main__":
    unittest.main()
