import base64
import json
import unittest
from datetime import date, datetime, timezone
from unittest.mock import patch

import numpy as np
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
        "measured_hours": [24, 24],
        "scheduled_players": [900, 2800],
        "scheduled_only": [0, 0],
    })


def daily_rows(*days):
    """Consecutive UTC days from 1 Dec 2026, one dict of columns per day."""
    defaults = {
        "peak_players": 1000, "avg_players": 800.0, "avg_players_7d": None,
        "best_rank": None, "peak_change_pct_wow": None, "measured_hours": 24,
        "scheduled_players": 700, "scheduled_only": 0,
    }
    return pd.DataFrame([
        {"observation_date": date(2026, 12, day), **defaults, **columns}
        for day, columns in enumerate(days, start=1)
    ])


ONCE = {"peak_players": 500, "avg_players": 500.0, "measured_hours": 1,
        "scheduled_players": 500, "scheduled_only": 1}


def player_days(rows=()):
    """One (appid, recent_days, is_current) row per game with player data."""
    return pd.DataFrame(list(rows),
                        columns=["appid", "recent_days", "is_current"])


def fake_read_sql(review_time=REVIEWS_COLLECTED, daily=daily_with_a_gap,
                  with_players=(), hourly=()):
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
        "FROM player_observations WHERE appid": lambda: pd.DataFrame(
            hourly, columns=["run_id", "collected_at", "source_measured_at",
                             "current_players"]),
    }

    def read_sql(query, params=()):
        for marker, rows in answers.items():
            if marker in query:
                return rows()
        return pd.DataFrame()

    return read_sql


def chart_values(values):
    """A trace's numbers; Plotly packs numeric columns as base64."""
    if isinstance(values, dict):
        values = np.frombuffer(base64.b64decode(values["bdata"]),
                               dtype=values["dtype"]).tolist()
    return [None if value is None or pd.isna(value) else value
            for value in values]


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

    def shown_lines(self, app, chart=0):
        """The names of a chart's lines and their values, gaps as None."""
        figure = json.loads(app.get("plotly_chart")[chart].proto.spec)
        return {trace["name"]: chart_values(trace["y"])
                for trace in figure["data"]}

    def average_tile(self, app):
        (tile,) = [m for m in app.metric if m.label == "7-day avg"]
        return tile

    def card_captions(self, app):
        return [c.value for c in app.caption]

    def test_a_partial_day_has_a_peak_but_no_average(self):
        app = self.run_page(fake_read_sql(daily=lambda: daily_rows(
            {}, {"measured_hours": 5, "peak_players": 3000,
                 "avg_players": 2900.0},
        )))

        self.assertEqual(len(app.exception), 0)
        lines = self.shown_lines(app)
        self.assertEqual(lines["Daily peak"], [1000, 3000])
        self.assertEqual(lines["Daily average"], [800, None])
        table = app.dataframe[0].value
        self.assertEqual(table["Peak"].tolist(), [3000, 1000])
        self.assertTrue(pd.isna(table["Average"].iloc[0]))
        self.assertTrue(any(
            "only for days with counts in at least 20 hours" in text
            and "Today's peak can still rise" in text
            for text in self.card_captions(app)
        ))

    def test_a_once_a_day_game_shows_one_line(self):
        recent = datetime.now(timezone.utc).replace(tzinfo=None)
        app = self.run_page(fake_read_sql(
            daily=lambda: daily_rows(*[ONCE] * 5),
            hourly=[(1, recent, None, 500)],
        ))

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(self.shown_lines(app), {"Players": [500] * 5})
        # No hourly chart, and no rank chart outside the top 100.
        self.assertEqual(len(app.get("plotly_chart")), 1)
        self.assertEqual(list(app.dataframe[0].value.columns),
                         ["UTC day", "Players"])
        self.assertIn(
            "One Valve player count a day, always at about the same hour. "
            "It shows the trend, not the day's peak. Gaps are days without "
            "that count; dotted lines are the developer's patch notes.",
            self.card_captions(app),
        )

    def test_an_explorer_day_does_not_change_the_page(self):
        explorer = {"peak_players": 2500, "avg_players": 1500.0,
                    "avg_players_7d": 1500.0, "measured_hours": 24,
                    "scheduled_players": 510}
        app = self.run_page(fake_read_sql(
            daily=lambda: daily_rows(*[ONCE] * 5, explorer)))

        # The line keeps to the fixed hour instead of jumping to 2,500.
        self.assertEqual(self.shown_lines(app),
                         {"Players": [500] * 5 + [510]})
        # Its one full day is not a 7-day average.
        self.assertEqual(self.average_tile(app).value, "—")

    def test_an_hourly_game_has_an_hourly_chart(self):
        recent = datetime.now(timezone.utc).replace(tzinfo=None)
        app = self.run_page(fake_read_sql(hourly=[(1, recent, None, 500)]))

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(len(app.get("plotly_chart")), 2)
        self.assertIn("Current players", self.shown_lines(app, chart=1))

    def test_no_seven_day_average_is_a_dash(self):
        app = self.run_page(fake_read_sql(
            daily=lambda: daily_rows(*[ONCE] * 5)))

        self.assertEqual(self.average_tile(app).value, "—")
        self.assertEqual(self.average_tile(app).delta, "")

    def test_the_weekly_change_is_the_newest_known_and_names_its_day(self):
        # Today is not a full day yet, so it has no change of its own.
        app = self.run_page(fake_read_sql(daily=lambda: daily_rows(
            {"peak_change_pct_wow": 50.0},
            {"peak_change_pct_wow": -12.34},
            {"measured_hours": 9, "avg_players_7d": 800.0},
        )))

        self.assertEqual(self.average_tile(app).value, "800")
        self.assertEqual(self.average_tile(app).delta,
                         "-12.3% WoW, 2 Dec")

    def test_a_random_game_has_hourly_data(self):
        queries = []
        fake = fake_read_sql(with_players=[(10, 0, 1), (730, 14, 1)])

        def recording(query, params=()):
            queries.append(query)
            return fake(query, params)

        app = self.run_page(recording)

        self.assertEqual(app.header[0].value, "Game B")
        (choice,) = [q for q in queries if "AS recent_days" in q]
        self.assertIn("measured_hours >= 12", choice)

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
                "measured_hours": [24] * 20,
                "scheduled_players": range(20),
                "scheduled_only": [0] * 20,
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
