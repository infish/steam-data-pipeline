import unittest
from datetime import date, datetime
from unittest.mock import patch

import pandas as pd
import streamlit as st
from streamlit.testing.v1 import AppTest

import dashboard_common

PLAYERS_MEASURED = datetime(2026, 12, 19, 16, 37)  # 17:37 in Prague.
REVIEWS_COLLECTED = datetime(2026, 12, 19, 5, 10)  # 06:10 in Prague.


def daily_with_a_gap():
    # 2026-12-02 is missing: no data that UTC day.
    return pd.DataFrame({
        "observation_date": [date(2026, 12, 1), date(2026, 12, 3)],
        "peak_players": [1000, 3000],
        "avg_players": [800.0, 2500.0],
        "avg_players_7d": [800.0, 1650.0],
        "best_rank": [None, None],
        "peak_change_pct_wow": [None, None],
    })


def player_days(rows=()):
    """One (appid, recent_days, is_current) row per game with player data."""
    return pd.DataFrame(list(rows),
                        columns=["appid", "recent_days", "is_current"])


def fake_read_sql(review_time=REVIEWS_COLLECTED, daily=daily_with_a_gap,
                  with_players=()):
    answers = {
        "AS recent_days": lambda: player_days(with_players),
        "FROM games\n    WHERE EXISTS": lambda: pd.DataFrame(
            {"appid": [10, 730], "name": ["Game A", "Game B"]}),
        "FROM mart_player_trends": daily,
        "MAX(collected_at) AS reviews_collected_at": lambda: pd.DataFrame(
            {"reviews_collected_at": [review_time]}),
        "player_rank,\n": lambda: pd.DataFrame({
            "current_players": [2000], "player_rank": [5],
            "measured_at": [PLAYERS_MEASURED]}),
        "FROM game_events": lambda: pd.DataFrame(
            columns=["event_time", "title", "url"]),
        "MIN(run_id) AS run_id": lambda: pd.DataFrame({"run_id": [None]}),
        "FROM pipeline_runs": lambda: pd.DataFrame(
            columns=["run_id", "finished_at"]),
        "FROM player_observations WHERE appid": lambda: pd.DataFrame(
            columns=["run_id", "collected_at", "source_measured_at",
                     "current_players"]),
    }

    def read_sql(query, params=()):
        for marker, rows in answers.items():
            if marker in query:
                return rows()
        return pd.DataFrame()

    return read_sql


class GameDetailPageTests(unittest.TestCase):
    def setUp(self):
        st.cache_data.clear()

    def run_page(self, read_sql, appid=None):
        with patch.object(dashboard_common, "read_sql", read_sql):
            app = AppTest.from_file(
                "../src/dashboard_pages/1_Game_detail.py",
                default_timeout=30,
            )
            if appid is not None:
                app.query_params["appid"] = appid
            app.run()

        return app

    def test_says_when_players_and_reviews_were_measured(self):
        app = self.run_page(fake_read_sql())

        self.assertEqual(len(app.exception), 0)
        self.assertIn(
            "Players measured 19 Dec 2026, 17:37 CET. "
            "Reviews from 19 Dec 2026, 06:10 CET.",
            [c.value for c in app.caption],
        )

    def test_credits_the_publisher_for_the_art(self):
        read_sql = fake_read_sql()

        def with_publisher(query, params=()):
            if "SELECT publisher FROM games" in query:
                return pd.DataFrame({"publisher": ["Big *Fish* Games"]})
            return read_sql(query, params)

        app = self.run_page(with_publisher)

        self.assertIn(
            r"Background art: © Big \*Fish\* Games, via Steam",
            [c.value for c in app.caption],
        )

    def test_unknown_publisher_still_gets_a_credit(self):
        app = self.run_page(fake_read_sql())

        self.assertIn("Background art: © its publisher, via Steam",
                      [c.value for c in app.caption])

    def price_shown(self, details):
        """The Price metric of a game the Store lists without a price."""
        read_sql = fake_read_sql()

        def without_price(query, params=()):
            if "FROM mart_price_status" in query:
                return pd.DataFrame({"price_state": ["no_price"]})
            if "SELECT * FROM game_details" in query:
                return details
            if "FROM game_genres" in query:
                return pd.DataFrame({"description": ["Action"]})
            if "FROM data_quality_results" in query:
                return pd.DataFrame(columns=["check_name", "status"])
            return read_sql(query, params)

        app = self.run_page(without_price)
        self.assertEqual(len(app.exception), 0)
        (shown,) = [m.value for m in app.metric if m.label == "Price"]
        return shown

    def test_a_game_without_a_price_is_free_only_when_steam_says_so(self):
        # The rest of the page reads the other columns.
        columns = ["store_available", "release_date", "release_date_text",
                   "required_age", "metacritic_score", "platform_windows",
                   "platform_mac", "platform_linux", "details_fetched_at"]

        for is_free, expected in ((1, "Free"), (0, "No price"),
                                  (None, "No price")):
            with self.subTest(is_free=is_free):
                st.cache_data.clear()
                details = pd.DataFrame([dict.fromkeys(columns)])
                details["is_free"] = [is_free]
                self.assertEqual(self.price_shown(details), expected)

    def test_a_game_without_a_price_or_store_details_has_no_price(self):
        self.assertEqual(self.price_shown(pd.DataFrame()), "No price")

    def test_no_reviews_yet_shows_a_dash(self):
        app = self.run_page(fake_read_sql(review_time=None))

        self.assertIn(
            "Players measured 19 Dec 2026, 17:37 CET. Reviews from —.",
            [c.value for c in app.caption],
        )

    def test_daily_players_exact_values_keep_the_missing_day(self):
        app = self.run_page(fake_read_sql())

        self.assertEqual([e.label for e in app.expander],
                         ["Show exact values"])
        table = app.dataframe[0].value
        self.assertEqual(list(table.columns),
                         ["UTC day", "Peak", "Average", "7-day avg"])
        # Newest first, and the missing day is a row, not skipped.
        self.assertEqual(len(table), 3)
        self.assertEqual(table["UTC day"].iloc[1], pd.Timestamp("2026-12-02"))
        self.assertTrue(pd.isna(table["Peak"].iloc[1]))
        self.assertEqual(table["Peak"].iloc[0], 3000)

    def test_exact_values_stop_at_14_days(self):
        days = pd.date_range("2026-11-01", periods=20).date

        def long_daily():
            return pd.DataFrame({
                "observation_date": days,
                "peak_players": range(20),
                "avg_players": range(20),
                "avg_players_7d": range(20),
                "best_rank": [None] * 20,
                "peak_change_pct_wow": [None] * 20,
            })

        app = self.run_page(fake_read_sql(daily=long_daily))

        self.assertEqual(len(app.dataframe[0].value), 14)

    def test_appid_in_the_address_picks_that_game(self):
        app = self.run_page(fake_read_sql(), appid="730")

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(app.selectbox[0].value, 730)
        self.assertEqual(app.header[0].value, "Game B")

    def test_opens_on_a_game_with_player_data(self):
        # Game A comes first by name but has no player data.
        app = self.run_page(fake_read_sql(with_players=[(730, 14, 1)]))

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(app.header[0].value, "Game B")
        self.assertEqual(app.query_params["appid"], ["730"])

    def test_unknown_appid_opens_a_game_with_player_data(self):
        app = self.run_page(fake_read_sql(with_players=[(730, 14, 1)]),
                            appid="999")

        self.assertEqual(app.header[0].value, "Game B")

    def test_a_chosen_game_without_player_data_still_opens(self):
        app = self.run_page(fake_read_sql(with_players=[(730, 14, 1)]),
                            appid="10")

        self.assertEqual(app.header[0].value, "Game A")

    def test_no_player_data_at_all_opens_the_first_game(self):
        app = self.run_page(fake_read_sql())

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(app.header[0].value, "Game A")

    def test_the_random_game_stays_when_the_page_reruns(self):
        read_sql = fake_read_sql(with_players=[(10, 14, 1), (730, 14, 1)])
        app = self.run_page(read_sql)
        opened = app.header[0].value

        with patch.object(dashboard_common, "read_sql", read_sql):
            for _ in range(10):
                app.run()
                self.assertEqual(app.header[0].value, opened)

    def art_css(self, app):
        return [h.proto.body for h in app.get("html")
                if "library_hero" in h.proto.body]

    def test_background_art_follows_the_chosen_game(self):
        app = self.run_page(fake_read_sql(), appid="10")
        self.assertEqual(len(self.art_css(app)), 1)
        self.assertIn("/apps/10/", self.art_css(app)[0])

        with patch.object(dashboard_common, "read_sql", fake_read_sql()):
            app.selectbox[0].select(730).run()

        self.assertEqual(len(self.art_css(app)), 1)
        self.assertIn("/apps/730/", self.art_css(app)[0])

    def test_game_art_is_the_only_backdrop(self):
        app = self.run_page(fake_read_sql(), appid="10")
        backdrops = [h.proto.body for h in app.get("html")
                     if ".stMain::before" in h.proto.body]

        self.assertEqual(backdrops, self.art_css(app))

    def test_address_follows_the_chosen_game(self):
        app = self.run_page(fake_read_sql())
        self.assertEqual(app.query_params["appid"], ["10"])

        with patch.object(dashboard_common, "read_sql", fake_read_sql()):
            app.selectbox[0].select(730).run()

        self.assertEqual(app.selectbox[0].value, 730)
        self.assertEqual(app.query_params["appid"], ["730"])
        self.assertEqual(app.header[0].value, "Game B")


if __name__ == "__main__":
    unittest.main()
