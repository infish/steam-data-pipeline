import os
import unittest
from datetime import date, datetime, timedelta
from unittest.mock import patch

from reprocess import reprocess_run

from .base import CANNED_RESPONSES, CANNED_TOP_GAMES, IntegrationTestCase


def at(day):
    moment = datetime(2026, 10, day, 18, 0)
    return lambda: moment


class DimensionsIntegrationTests(IntegrationTestCase):
    def names(self, table, appid):
        return [
            row["name"]
            for row in self.query(
                f"SELECT companies.name FROM {table}"
                " JOIN companies USING (company_id)"
                " WHERE appid = %s ORDER BY position",
                (appid,)
            )
        ]

    # Store details off: once a game has them, its company links come from
    # the Store instead (test_catalog_sources.py).
    @patch.dict(os.environ, {"STORE_DETAILS_PER_RUN": "0"})
    def test_company_links_are_parsed_from_steamspy_strings(self):
        top_games = {
            **CANNED_TOP_GAMES,
            "730": {
                **CANNED_TOP_GAMES["730"],
                "developer": "Valve, Inc., Hidden Path Entertainment",
                "publisher": "Valve",
            },
        }

        self.run_job("catalog_daily", {"steamspy_all": top_games})

        self.assertEqual(
            self.names("game_developers", 730),
            ["Valve, Inc.", "Hidden Path Entertainment"]
        )
        self.assertEqual(self.names("game_publishers", 730), ["Valve"])
        # One company row per distinct name across all games.
        self.assertEqual(
            sorted(row["name"] for row in self.query(
                "SELECT name FROM companies"
            )),
            ["Hidden Path Entertainment", "Valve", "Valve, Inc."]
        )
        # The raw string is kept on the games row.
        (game,) = self.query("SELECT developer FROM games WHERE appid = 730")
        self.assertEqual(
            game["developer"],
            "Valve, Inc., Hidden Path Entertainment"
        )

    # Store details off: once a game has them, its company links come from
    # the Store instead (test_catalog_sources.py).
    @patch.dict(os.environ, {"STORE_DETAILS_PER_RUN": "0"})
    def test_names_equal_under_the_collation_share_one_company(self):
        # Real catalogs spell one company with different case or accents in
        # the same run. MySQL treats them as one key, so the batched upsert
        # must not touch the auto-increment column of a row it just created
        # (error 1869 on the first live run).
        top_games = {
            **CANNED_TOP_GAMES,
            "730": {
                **CANNED_TOP_GAMES["730"],
                "developer": "Valve",
                "publisher": "VALVE",
            },
            "620": {
                **CANNED_TOP_GAMES["620"],
                "developer": "Ubisoft",
                "publisher": "Ubísoft",
            },
        }

        run_id = self.run_job("catalog_daily", {"steamspy_all": top_games})

        self.assertEqual(self.run_row(run_id)["status"], "SUCCESS")
        self.assertEqual(self.names("game_developers", 730), ["Valve"])
        self.assertEqual(self.names("game_publishers", 730), ["Valve"])
        self.assertEqual(self.names("game_publishers", 620), ["Ubisoft"])
        self.assertEqual(
            sorted(row["name"] for row in self.query(
                "SELECT name FROM companies"
            )),
            ["Ubisoft", "Valve"]
        )

    # Store details off: once a game has them, its company links come from
    # the Store instead (test_catalog_sources.py).
    @patch.dict(os.environ, {"STORE_DETAILS_PER_RUN": "0"})
    def test_very_long_developer_and_publisher_strings_load(self):
        # Run 3311 (19 Dec 2026) failed with MySQL 1406 "Data too long for
        # column 'developer'": a SteamSpy game listed more than 500
        # characters of companies. The whole string is kept, and a single
        # name longer than companies.name is cut, not a failed run.
        many_companies = ", ".join(f"Studio Number {i:03d}" for i in range(40))
        one_long_name = "Very Long Studio " * 30
        top_games = {
            **CANNED_TOP_GAMES,
            "730": {
                **CANNED_TOP_GAMES["730"],
                "developer": many_companies,
                "publisher": one_long_name.strip(),
                "genre": ", ".join(f"Genre {i:03d}" for i in range(60)),
            },
        }
        self.assertGreater(len(many_companies), 600)
        self.assertGreater(len(one_long_name), 500)

        run_id = self.run_job("catalog_daily", {"steamspy_all": top_games})

        self.assertEqual(self.run_row(run_id)["status"], "SUCCESS")
        (game,) = self.query(
            "SELECT developer, publisher, genre FROM games WHERE appid = 730"
        )
        self.assertEqual(game["developer"], many_companies)
        self.assertEqual(game["publisher"], one_long_name.strip())
        self.assertEqual(
            game["genre"], top_games["730"]["genre"]
        )
        developers = self.names("game_developers", 730)
        self.assertEqual(len(developers), 40)
        self.assertEqual(developers[0], "Studio Number 000")
        (publisher,) = self.names("game_publishers", 730)
        self.assertEqual(len(publisher), 255)

    def test_store_details_and_tags_fill_the_bridge_tables(self):
        self.run_catalog_and_refresh()

        details = {
            row["appid"]: row
            for row in self.query("SELECT * FROM game_details")
        }
        self.assertEqual(sorted(details), [570, 620, 730, 427520])

        portal = details[620]
        self.assertTrue(portal["store_available"])
        self.assertEqual(portal["release_date"], date(2011, 4, 18))
        self.assertEqual(portal["metacritic_score"], 95)
        self.assertEqual(
            (portal["platform_windows"], portal["platform_mac"],
             portal["platform_linux"]),
            (1, 0, 1)
        )
        self.assertEqual(portal["is_free"], 0)

        counter_strike = details[730]
        self.assertEqual(counter_strike["is_free"], 1)
        self.assertIsNone(counter_strike["metacritic_score"])

        self.assertEqual(
            [row["description"] for row in self.query(
                "SELECT description FROM game_genres JOIN genres"
                " USING (genre_id) WHERE appid = 620 ORDER BY genre_id"
            )],
            ["Action", "Adventure"]
        )
        self.assertEqual(
            self.query(
                "SELECT COUNT(*) AS n FROM game_categories WHERE appid = 620"
            )[0]["n"],
            32
        )

        languages = {
            row["name"]: row["full_audio"]
            for row in self.query(
                "SELECT name, full_audio FROM game_languages JOIN languages"
                " USING (language_id) WHERE appid = 620"
            )
        }
        self.assertEqual(languages["English"], 1)
        self.assertEqual(languages["Czech"], 0)

        tags = {
            row["name"]: row["votes"]
            for row in self.query(
                "SELECT name, votes FROM game_tags JOIN tags USING (tag_id)"
                " WHERE appid = 730"
            )
        }
        self.assertEqual(len(tags), 20)
        self.assertEqual(tags["FPS"], 91172)
        self.assertIsNotNone(counter_strike["tags_fetched_at"])

        # Lookups hold each value once across games.
        (action,) = self.query(
            "SELECT COUNT(*) AS n FROM genres WHERE description = 'Action'"
        )
        self.assertEqual(action["n"], 1)

    def refreshed(self, run_id):
        return sorted(
            row["appid"]
            for row in self.query(
                "SELECT appid FROM game_details WHERE run_id = %s",
                (run_id,)
            )
        )

    def tag_requests(self, run_id):
        return sorted(
            int(row["appid"])
            for row in self.query(
                "SELECT JSON_UNQUOTE(JSON_EXTRACT(request_params, '$.appid'))"
                " AS appid FROM raw_api_responses"
                " WHERE run_id = %s AND source = 'steamspy_appdetails'",
                (run_id,)
            )
        )

    def test_tags_are_fetched_again_only_after_tag_refresh_days(self):
        # Day 1 fetches every game's tags; day 2 refreshes Store details
        # again but keeps tags younger than TAG_REFRESH_DAYS.
        with patch.dict(os.environ, {"TAG_REFRESH_DAYS": "30"}):
            first = self.run_catalog_and_refresh(now_fn=at(1))
            second = self.run_catalog_and_refresh(now_fn=at(2))

        # The refresh runs fetch the tags; the tracked app's SteamSpy
        # lookup for its games row happens in the catalog runs.
        self.assertEqual(self.tag_requests(first), [570, 620, 730, 427520])
        self.assertEqual(self.refreshed(second), [570, 620, 730, 427520])
        self.assertEqual(self.tag_requests(second), [])
        (fetched,) = self.query(
            "SELECT tags_fetched_at FROM game_details WHERE appid = 730"
        )
        self.assertEqual(fetched["tags_fetched_at"].day, 1)

        # 0 restores fetching tags with every Store refresh.
        with patch.dict(os.environ, {"TAG_REFRESH_DAYS": "0"}):
            third = self.run_catalog_and_refresh(now_fn=at(3))

        self.assertEqual(self.tag_requests(third), [570, 620, 730, 427520])

    def test_each_game_has_its_own_tag_interval(self):
        # 75% to 100% of TAG_REFRESH_DAYS by app ID, so tags fetched in the
        # same week no longer all fall due in the same week again. With 30
        # days: 620 and 427520 after 24 days, 730 after 24.75, 570 after
        # 27.75.
        with patch.dict(os.environ, {"TAG_REFRESH_DAYS": "30"}):
            self.run_catalog_and_refresh(now_fn=at(1))
            day_26 = self.run_catalog_and_refresh(now_fn=at(26))
            day_29 = self.run_catalog_and_refresh(now_fn=at(29))

        self.assertEqual(self.tag_requests(day_26), [620, 730, 427520])
        self.assertEqual(self.tag_requests(day_29), [570])

    def test_each_run_refreshes_the_stalest_games(self):
        with patch.dict(os.environ, {"STORE_DETAILS_PER_RUN": "2"}):
            first = self.run_catalog_and_refresh(now_fn=at(1))
            first_set = self.refreshed(first)
            second = self.run_catalog_and_refresh(now_fn=at(2))
            second_set = self.refreshed(second)
            third = self.run_catalog_and_refresh(now_fn=at(3))

        # Games without details first (by appid), then the oldest refresh.
        self.assertEqual(first_set, [570, 620])
        self.assertEqual(second_set, [730, 427520])
        self.assertEqual(self.refreshed(third), [570, 620])

    @patch.dict(os.environ, {"STORE_DETAILS_PER_RUN": "1"})
    def test_a_game_the_store_does_not_sell_waits_for_its_turn(self):
        # One game a day; 427520 is delisted on its first refresh (day 4).
        delisted = {"store_appdetails:427520": {"427520": {"success": False}}}
        picked = [
            self.refreshed(self.run_catalog_and_refresh(
                delisted, now_fn=at(day)
            ))
            for day in (1, 2, 3, 4, 5)
        ]

        self.assertEqual(picked[:4], [[570], [620], [730], [427520]])
        # Day 5 takes the oldest refresh (570), not the delisted game,
        # which never gets a Store name (it headed the list every run).
        self.assertEqual(picked[4], [570])

    def test_reprocessing_an_older_refresh_keeps_the_newer_details(self):
        older = self.run_catalog_and_refresh(now_fn=at(1))
        renamed = {"570": {
            "success": True,
            "data": {
                **CANNED_RESPONSES["store_appdetails:570"]["570"]["data"],
                "name": "Dota 2 (renamed)",
            },
        }}
        self.run_catalog_and_refresh(
            {"store_appdetails:570": renamed}, now_fn=at(2)
        )

        reprocess_run(older)

        (dota,) = self.query(
            "SELECT games.name, details.details_fetched_at FROM games"
            " JOIN game_details AS details USING (appid) WHERE appid = 570"
        )
        self.assertEqual(dota["name"], "Dota 2 (renamed)")
        self.assertEqual(dota["details_fetched_at"], at(2)())

    @patch.dict(os.environ, {"TAG_REFRESH_DAYS": "0"})
    def test_a_failed_refresh_keeps_previous_details(self):
        # Tags are fetched with every refresh here (TAG_REFRESH_DAYS 0), so
        # a failed Store request is seen next to a successful tag refresh.
        self.run_catalog_and_refresh(now_fn=at(1))
        (before,) = self.query("SELECT * FROM game_details WHERE appid = 620")

        with self.assertLogs(level="WARNING") as logs:
            run_id = self.run_catalog_and_refresh(
                {"store_appdetails:620": (503, {"error": "busy"})},
                now_fn=at(2)
            )

        (after,) = self.query("SELECT * FROM game_details WHERE appid = 620")
        # The Store details are unchanged; the SteamSpy tags were refreshed.
        self.assertGreater(after.pop("tags_fetched_at"),
                           before.pop("tags_fetched_at"))
        self.assertEqual(after, before)
        self.assertIn(
            "Store details failed for 1 game(s), kept previous details: 620",
            "\n".join(logs.output)
        )
        self.assertIn(
            "Store details failed for 1 game(s)",
            self.run_row(run_id)["warning_message"]
        )

    def test_a_malformed_store_answer_keeps_the_details(self):
        self.run_catalog_and_refresh(now_fn=at(1))

        with self.assertLogs(level="WARNING"):
            run_id = self.run_catalog_and_refresh(
                {"store_appdetails:570": {}}, now_fn=at(2)
            )

        (dota,) = self.query("SELECT * FROM game_details WHERE appid = 570")
        self.assertEqual(dota["store_available"], 1)
        self.assertEqual(dota["details_fetched_at"], at(1)())
        self.assertIn(
            "Store details failed for 1 game(s)",
            self.run_row(run_id)["warning_message"]
        )

    def test_delisted_game_is_marked_unavailable_and_keeps_details(self):
        self.run_catalog_and_refresh(now_fn=at(1))

        self.run_catalog_and_refresh(
            {"store_appdetails:570": {"570": {"success": False}}},
            now_fn=at(2)
        )

        (dota,) = self.query("SELECT * FROM game_details WHERE appid = 570")
        self.assertEqual(dota["store_available"], 0)
        self.assertEqual(dota["release_date"], date(2013, 7, 9))
        self.assertEqual(dota["details_fetched_at"], at(2)())
        self.assertEqual(
            self.query(
                "SELECT COUNT(*) AS n FROM game_genres WHERE appid = 570"
            )[0]["n"],
            2
        )

    def test_unparseable_release_date_is_null_with_a_warning(self):
        odd_date = {"570": {
            "success": True,
            "data": {
                **CANNED_RESPONSES["store_appdetails:570"]["570"]["data"],
                "release_date": {"coming_soon": False, "date": "Summer 2013"},
            },
        }}

        with self.assertLogs(level="WARNING"):
            run_id = self.run_catalog_and_refresh(
                {"store_appdetails:570": odd_date}
            )

        (dota,) = self.query("SELECT * FROM game_details WHERE appid = 570")
        self.assertIsNone(dota["release_date"])
        self.assertEqual(dota["release_date_text"], "Summer 2013")
        self.assertIn(
            "Unparseable release dates stored as NULL for 1 game(s):"
            " 570: 'Summer 2013'",
            self.run_row(run_id)["warning_message"]
        )

    def test_coming_soon_dates_are_null_without_a_warning(self):
        coming_soon = {"570": {
            "success": True,
            "data": {
                **CANNED_RESPONSES["store_appdetails:570"]["570"]["data"],
                "release_date": {"coming_soon": True, "date": "Q1 2027"},
            },
        }}

        run_id = self.run_catalog_and_refresh(
            {"store_appdetails:570": coming_soon}
        )

        (dota,) = self.query("SELECT * FROM game_details WHERE appid = 570")
        self.assertIsNone(dota["release_date"])
        self.assertEqual(dota["coming_soon"], 1)
        self.assertIsNone(self.run_row(run_id)["warning_message"])


if __name__ == "__main__":
    unittest.main()
