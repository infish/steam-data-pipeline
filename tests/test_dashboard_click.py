"""Which game Game detail opens: a clicked one, or one with data."""

import unittest

import pandas as pd

from dashboard_data import (
    chart_clicked_appid,
    games_worth_opening,
    query_appid,
    table_clicked_appid,
)


class QueryAppidTests(unittest.TestCase):
    KNOWN = [10, 730]

    def test_known_appid_from_the_address(self):
        self.assertEqual(query_appid("730", self.KNOWN), 730)

    def test_missing_appid_gives_none(self):
        self.assertIsNone(query_appid(None, self.KNOWN))

    def test_text_that_is_not_a_number_gives_none(self):
        self.assertIsNone(query_appid("abc", self.KNOWN))

    def test_unknown_game_gives_none(self):
        self.assertIsNone(query_appid("999", self.KNOWN))

    def test_repeated_parameter_uses_the_last_value(self):
        self.assertEqual(query_appid(["10", "730"], self.KNOWN), 730)


class GamesWorthOpeningTests(unittest.TestCase):
    KNOWN = [10, 620, 730]

    def games(self, *rows):
        return games_worth_opening(
            pd.DataFrame(list(rows),
                         columns=["appid", "recent_days", "is_current"]),
            self.KNOWN,
        )

    def test_games_with_a_week_of_current_data(self):
        self.assertEqual(self.games((10, 7, 1), (620, 6, 1), (730, 14, 1)),
                         [10, 730])

    def test_a_game_no_longer_measured_is_left_out(self):
        self.assertEqual(self.games((10, 9, 0), (730, 14, 1)), [730])

    def test_too_little_data_everywhere_gives_any_game_with_players(self):
        self.assertEqual(self.games((10, 1, 1), (620, 2, 0)), [10, 620])

    def test_games_counted_once_a_day_are_the_last_choice(self):
        # recent_days counts days with 12 or more measured hours, so a game
        # with one count a day has none.
        self.assertEqual(self.games((10, 0, 1), (620, 3, 0)), [620])
        self.assertEqual(self.games((10, 0, 1)), [10])

    def test_no_player_data_gives_the_first_known_game(self):
        self.assertEqual(self.games(), [10])

    def test_games_missing_from_the_dropdown_are_left_out(self):
        self.assertEqual(self.games((999, 14, 1), (730, 14, 1)), [730])


class ChartClickTests(unittest.TestCase):
    def test_clicked_bar_gives_its_appid(self):
        # The appid rides along as the last customdata value of each bar.
        event = {"selection": {"points": [
            {"point_index": 1, "y": "Game B", "customdata": [2, 620]},
        ]}}

        self.assertEqual(chart_clicked_appid(event), 620)

    def test_bar_customdata_as_numbered_dict(self):
        # What Streamlit 1.52 really sends for a horizontal bar chart.
        event = {"selection": {"points": [
            {"point_index": 2, "y": "Counter-Strike 2",
             "customdata": {"0": 1, "1": 730}},
        ]}}

        self.assertEqual(chart_clicked_appid(event), 730)

    def test_nothing_clicked_gives_none(self):
        self.assertIsNone(chart_clicked_appid({"selection": {"points": []}}))

    def test_no_event_gives_none(self):
        self.assertIsNone(chart_clicked_appid(None))

    def test_bar_without_customdata_gives_none(self):
        event = {"selection": {"points": [{"point_index": 0}]}}

        self.assertIsNone(chart_clicked_appid(event))


class TableClickTests(unittest.TestCase):
    APPIDS = pd.Series([730, 570, 620])

    def test_clicked_row_gives_its_appid(self):
        event = {"selection": {"rows": [2], "columns": [], "cells": []}}

        self.assertEqual(table_clicked_appid(event, self.APPIDS), 620)

    def test_clicked_cell_gives_its_row_appid(self):
        event = {"selection": {"rows": [], "columns": [],
                               "cells": [(1, "Game")]}}

        self.assertEqual(table_clicked_appid(event, self.APPIDS), 570)

    def test_nothing_clicked_gives_none(self):
        event = {"selection": {"rows": [], "columns": [], "cells": []}}

        self.assertIsNone(table_clicked_appid(event, self.APPIDS))

    def test_no_event_gives_none(self):
        self.assertIsNone(table_clicked_appid(None, self.APPIDS))


if __name__ == "__main__":
    unittest.main()
