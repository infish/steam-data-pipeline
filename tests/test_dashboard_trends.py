import json
import unittest
from datetime import date, datetime, timedelta, timezone
from unittest.mock import patch

import pandas as pd
import streamlit as st
from streamlit.testing.v1 import AppTest

import dashboard_common
from dashboard_style import STEAM_BLUE_CSS

NOW = datetime.now(timezone.utc).replace(
    tzinfo=None, minute=7, second=0, microsecond=0
)


def hourly_totals():
    hours = [NOW - timedelta(hours=h) for h in range(24 * 10)]
    return pd.DataFrame({
        "run_id": range(len(hours)),
        "measured_at": hours,
        "players": [4_000_000 + 100_000 * (h.hour % 12) for h in hours],
        "games": 100,
    })


FAKE = {
    "source = 'top100'": hourly_totals,
    "FROM mart_player_peak_hours": lambda: pd.DataFrame(
        {"hour": [15, 21, 4], "games": [40, 20, 3]}
    ),
    "board.rollup_date = (": lambda: pd.DataFrame({
        "appid": [1, 2, 3], "name": ["Climber", "Faller", "Newcomer"],
        "player_rank": [5, 30, 60], "last_week_rank": [40, 10, 148],
        "peak_players": [90_000, 20_000, 8_000],
        "rollup_date": [date.today()] * 3,
    }),
    "MIN(rollup_date) AS day": lambda: pd.DataFrame({"day": [date(2026, 10, 12)]}),
    "AS always": lambda: pd.DataFrame({"games": [80]}),
    "WITH RECURSIVE days": lambda: pd.DataFrame({
        "day": [date(2026, 11, 27), date(2026, 11, 28)],
        "priced": [6000, 6000], "on_sale": [1200, 1500],
        "avg_discount": [55.0, 60.0],
    }),
    "prices.is_current": lambda: pd.DataFrame({
        "name": ["Deal"], "discount_percent": [90], "price": [1.99],
        "full_price": [19.99],
        "valid_from": [datetime(2026, 11, 26, 6, 30)],
    }),
    "WITH latest AS": lambda: pd.DataFrame({
        "name": ["Kinder", "Harsher", "Too few"],
        "positive_now": [9_500, 6_000, 1_000],
        "total_now": [10_500, 10_200, 1_100],
        "positive_then": [9_000, 5_900, 990],
        "total_then": [10_000, 10_000, 1_090],
        "days": [28, 28, 28],
    }),
    "FROM mart_event_impact": lambda: pd.DataFrame({
        "appid": [730] * 13, "name": ["Counter-Strike 2"] * 13,
        "title": ["Release notes"] * 13,
        "event_time": [NOW - timedelta(days=d) for d in range(3, 16)],
        "avg_players_7d_before": [1_000_000.0] * 13,
        "avg_players_7d_after": [None] + [900_000.0] * 12,
        "change_pct": [None] + [-10.0] * 12,
        "has_data": [0] + [1] * 12,
    }),
}


def fake_read_sql(query, params=()):
    for marker, rows in FAKE.items():
        if marker in query:
            return rows()

    raise AssertionError(f"unexpected query: {query[:80]}")


def empty_read_sql(query, params=()):
    return fake_read_sql(query, params).iloc[0:0]


class TrendsPageTests(unittest.TestCase):
    def setUp(self):
        st.cache_data.clear()

    def run_page(self, read_sql):
        with patch.object(dashboard_common, "read_sql", read_sql):
            app = AppTest.from_file(
                "../src/dashboard_pages/5_Trends.py", default_timeout=30
            )
            app.run()

        return app

    def test_deep_blue_sits_behind_the_page(self):
        app = self.run_page(fake_read_sql)

        self.assertEqual(
            [h.proto.body for h in app.get("html")
             if ".stMain::before" in h.proto.body],
            [f"<style>{STEAM_BLUE_CSS}</style>"],
        )

    def test_every_tab_draws_from_its_data(self):
        app = self.run_page(fake_read_sql)

        self.assertEqual(len(app.exception), 0)
        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["New this week"], "1")
        self.assertEqual(metrics["On sale at last close"], "1,500")
        self.assertIn("Average discount at last close", metrics)
        # "Too few" has 10 new reviews, under the 100 needed.
        self.assertEqual(metrics["Games compared"], "2")

    def test_sales_cards_name_the_day_they_show(self):
        app = self.run_page(fake_read_sql)

        (on_sale,) = [
            metric for metric in app.metric
            if metric.label == "On sale at last close"
        ]
        self.assertIn("28 Nov 2026", on_sale.help)
        self.assertIn("UTC", on_sale.help)

    def test_an_empty_database_shows_notes_not_errors(self):
        app = self.run_page(empty_read_sql)

        self.assertEqual(len(app.exception), 0)
        self.assertGreaterEqual(len(app.info), 5)

    def test_sales_chart_has_exact_values_newest_first(self):
        app = self.run_page(fake_read_sql)

        self.assertEqual(len(app.exception), 0)
        self.assertIn("Show exact values", [e.label for e in app.expander])
        (table,) = [
            frame.value for frame in app.dataframe
            if "On sale" in frame.value.columns
        ]
        self.assertEqual(list(table.columns),
                         ["UTC day", "On sale", "Priced", "Share"])
        self.assertEqual(table["On sale"].tolist(), [1500, 1200])
        self.assertAlmostEqual(table["Share"].iloc[0], 25.0)

    def test_deepest_discounts_say_since_when(self):
        app = self.run_page(fake_read_sql)
        texts = " ".join(m.value for m in app.markdown)

        self.assertIn("Deepest discounts at last price check", texts)
        self.assertNotIn("Deepest discounts now", texts)
        (deals,) = [
            frame.value for frame in app.dataframe
            if "discount_percent" in frame.value.columns
        ]
        self.assertEqual(deals["since"].tolist(), [date(2026, 11, 26)])

    def test_every_update_with_enough_data_has_its_own_bar(self):
        app = self.run_page(fake_read_sql)

        (chart,) = [
            spec for spec in (json.loads(c.proto.spec)
                              for c in app.get("plotly_chart"))
            if "-10.0%" in json.dumps(spec)
        ]
        self.assertEqual(len(chart["data"][0]["text"]), 12)
        self.assertIn("Players after each update",
                      " ".join(m.value for m in app.markdown))


if __name__ == "__main__":
    unittest.main()
