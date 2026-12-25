import calendar
import json
import os
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from database.mysql_database import get_connection
from marts.build import build_marts
from marts.tests import MART_TESTS, run_mart_tests

from .base import IntegrationTestCase, review_summary


FIXTURES = Path(__file__).parents[1] / "fixtures" / "sources"
FIRST_DAY = date(2026, 9, 24)
DAYS = 14
FACTORIO_TOP100_DAYS = 5


def chart(measured_at, ranks):
    return {
        "valve_top_concurrent": {
            "response": {
                "last_update": calendar.timegm(measured_at.timetuple()),
                "ranks": [
                    {"rank": rank, "appid": appid, "concurrent_in_game": count}
                    for appid, rank, count in ranks
                ],
            }
        }
    }


def counter_strike_players(day_index):
    return 1_000_000 + day_index * 10_000


class MartIntegrationTests(IntegrationTestCase):
    def setUp(self):
        super().setUp()
        start = datetime.combine(FIRST_DAY, datetime.min.time())
        self.run_catalog_and_refresh(now_fn=lambda: start)

    def run_players(self, collected_at, ranks):
        return self.run_job(
            "players_hourly",
            chart(collected_at - timedelta(minutes=5), ranks),
            now_fn=lambda: collected_at
        )

    def seed_daily_players(self):
        for index in range(DAYS):
            day = FIRST_DAY + timedelta(days=index)
            ranks = [(730, 1, counter_strike_players(index))]

            if index < FACTORIO_TOP100_DAYS:
                ranks.append((427520, 98, 18_000))

            self.run_players(
                datetime.combine(day, datetime.min.time()).replace(hour=18),
                ranks
            )

        # One run stands for a whole day here: averages and changes only use
        # days with counts in at least 20 hours.
        self.execute("UPDATE player_daily SET measured_hours = 24")
        self.assertEqual(self.build(full=True), [])

    def add_day(self, appid, index, hours=24, avg=100, peak=None,
                scheduled=None, rank=None):
        """One player_daily row, index days after FIRST_DAY."""
        peak = avg if peak is None else peak
        self.execute(
            """
            INSERT INTO player_daily (
                appid, observation_date, peak_players, avg_players,
                min_players, observation_count, best_rank, measured_hours,
                scheduled_players, updated_at
            )
            VALUES (%s, %s, %s, %s, 0, %s, %s, %s, %s, %s)
            """,
            (appid, FIRST_DAY + timedelta(days=index), peak, avg, hours, rank,
             hours, scheduled, FIRST_DAY)
        )

    def add_scheduled_only_day(self, appid, index, players):
        self.add_day(appid, index, hours=1, avg=players, scheduled=players)

    def trends(self, appid):
        """mart_player_trends rows of a game, by days after FIRST_DAY."""
        return {
            (row["observation_date"] - FIRST_DAY).days: row
            for row in self.mart(
                "mart_player_trends", "WHERE appid = %s", (appid,)
            )
        }

    def seed_hourly_day(self, day, peak_utc_hour):
        # Collected at :05, so Valve's measurement time is on the hour.
        for hour in range(6, 19):
            players = 2_000_000 if hour == peak_utc_hour else 1_000_000
            self.run_players(
                datetime.combine(day, datetime.min.time()).replace(
                    hour=hour,
                    minute=5
                ),
                [(730, 1, players)]
            )

    def mart(self, table, where="", params=()):
        return self.query(f"SELECT * FROM {table} {where}", params)

    def build(self, full=False):
        connection = get_connection()

        try:
            return build_marts(connection, full=full)
        finally:
            connection.close()

    def checksums(self):
        connection = get_connection()

        try:
            cursor = connection.cursor()
            cursor.execute("CHECKSUM TABLE " + ", ".join(MART_TESTS))
            return dict(cursor.fetchall())
        finally:
            connection.close()

    @patch.dict(os.environ, {
        "STORE_DETAILS_PER_RUN": "0",
        "REVIEW_SUMMARIES_PER_RUN": "",
        "REVIEWS_REFRESH_DAYS": "1",
        "QUIET_REVIEWS_REFRESH_DAYS": "0",
    })
    def test_incremental_review_trends_equal_a_full_rebuild(self):
        # Six days of hourly-refresh summaries (570) and daily tracked
        # summaries with histograms; each run rebuilds the mart
        # incrementally (only the last days, plus the tracked apps).
        for index in range(1, 7):
            day = datetime.combine(FIRST_DAY + timedelta(days=index),
                                   datetime.min.time())
            morning, evening = day.replace(hour=10), day.replace(hour=18)

            if index == 5:
                # Renamed (as a Store details refresh would): a full rebuild
                # shows the new name on every day, and so must the mart.
                self.execute(
                    "UPDATE games SET name = 'Dota 2 (renamed)'"
                    " WHERE appid = 570"
                )

            self.run_job(
                "refresh_hourly",
                {"steam_review_summary:570": review_summary(800 + index, 200)},
                now_fn=lambda moment=morning: moment
            )
            self.run_job("reviews_daily", now_fn=lambda moment=evening: moment)

        order = "ORDER BY appid, observation_date"
        incremental = self.mart("mart_review_trends", order)
        connection = get_connection()

        try:
            self.assertEqual(build_marts(connection, full=True), [])
        finally:
            connection.close()

        self.assertEqual(self.mart("mart_review_trends", order), incremental)
        dota = [row for row in incremental if row["appid"] == 570]
        self.assertEqual([row["new_reviews"] for row in dota[-3:]], [1, 1, 1])
        self.assertEqual({row["name"] for row in dota}, {"Dota 2 (renamed)"})

    def assert_same_as_a_full_build(self):
        order = "ORDER BY appid, observation_date"
        incremental = self.mart("mart_player_trends", order)
        self.assertTrue(incremental)
        self.assertEqual(self.build(full=True), [])
        self.assertEqual(self.mart("mart_player_trends", order), incremental)

    def test_an_incremental_build_equals_a_full_build(self):
        # 730 is always hourly and in the chart; 620 leaves the chart on the
        # changed day; 570 is counted once a day, with one day as an
        # explorer.
        for index in range(12):
            self.add_day(730, index, avg=1000 + index * 7, rank=1 + index % 3)
            self.add_day(620, index, avg=500 - index, rank=90)

            if index == 10:
                self.add_day(570, index, avg=80, peak=120, scheduled=70)
            else:
                self.add_scheduled_only_day(570, index, 60 + index)

        self.assertEqual(self.build(), [])

        self.execute(
            "UPDATE player_daily SET peak_players = 9000, avg_players = 4000,"
            " best_rank = IF(appid = 620, NULL, best_rank)"
            " WHERE observation_date = %s AND appid IN (730, 620)",
            (FIRST_DAY + timedelta(days=11),)
        )
        self.execute("UPDATE games SET name = 'Dota 2 (renamed)'"
                     " WHERE appid = 570")
        self.add_day(730, 12, avg=1200, rank=2)
        self.add_scheduled_only_day(570, 12, 75)
        self.assertEqual(self.build(), [])

        self.assertEqual(self.trends(730)[12]["days_in_top100"], 13)
        self.assertTrue(self.trends(620)[10]["exited_top100"])
        self.assertEqual({row["name"] for row in self.trends(570).values()},
                         {"Dota 2 (renamed)"})
        self.assert_same_as_a_full_build()

    def test_an_incremental_build_leaves_older_days_alone(self):
        for index in range(12):
            self.add_day(730, index)

        self.build()
        self.execute("UPDATE mart_player_trends SET peak_players = 1")
        self.build()

        self.assertEqual(
            [index for index, row in self.trends(730).items()
             if row["peak_players"] == 1],
            list(range(9))
        )

    def test_days_missed_by_failed_builds_are_filled_in(self):
        for index in range(3):
            self.add_day(730, index, rank=1)

        self.build()

        for index in range(3, 10):
            self.add_day(730, index, rank=1)

        self.build()
        self.assertEqual(len(self.trends(730)), 10)
        self.assert_same_as_a_full_build()

    def test_rows_from_before_the_new_columns_are_rebuilt(self):
        for index in range(12):
            self.add_day(730, index)

        self.build()
        # What migration V17 leaves behind.
        self.execute("UPDATE mart_player_trends SET measured_hours = 0,"
                     " avg_players_7d = 1")
        self.build()
        self.assertEqual(
            {(row["measured_hours"], float(row["avg_players_7d"]))
             for row in self.trends(730).values()},
            {(24, 100.0)}
        )

    def test_averages_use_full_days_only(self):
        for index, (hours, average) in enumerate(
            ((24, 100), (5, 900), (24, 200))
        ):
            self.add_day(730, index, hours=hours, avg=average)
            self.add_scheduled_only_day(570, index, average)

        # 20 hours are a full day, 19 are not.
        self.add_day(620, 0, hours=20, avg=300)
        self.add_day(620, 1, hours=19, avg=900)
        self.build()

        rows = self.trends(730)
        self.assertEqual(float(rows[2]["avg_players_7d"]), 150.0)
        # Volatility needs two full days: 50 / 150.
        self.assertIsNone(rows[1]["volatility_7d_pct"])
        self.assertAlmostEqual(float(rows[2]["volatility_7d_pct"]), 33.33)
        self.assertEqual(float(self.trends(620)[1]["avg_players_7d"]), 300.0)

        for row in self.trends(570).values():
            self.assertTrue(row["scheduled_only"])
            self.assertIsNone(row["avg_players_7d"])
            self.assertIsNone(row["volatility_7d_pct"])

    def test_event_impact_uses_full_days_only(self):
        # Before the update two single counts at a busy hour, after it full
        # days: only the like days may be compared.
        run_id = self.execute(
            "INSERT INTO pipeline_runs (job_name, started_at, status)"
            " VALUES ('reviews_daily', %s, 'SUCCESS')", (FIRST_DAY,)
        )
        self.execute(
            "INSERT INTO game_events (gid, appid, event_time, title,"
            " is_patch_notes, is_developer_post, first_seen_at, run_id)"
            " VALUES ('1', 730, %s, 'Update', TRUE, TRUE, %s, %s)",
            (FIRST_DAY + timedelta(days=4), FIRST_DAY, run_id)
        )
        self.add_day(730, 0, avg=100)
        self.add_day(730, 1, hours=19, avg=900)
        self.add_scheduled_only_day(730, 2, 900)
        self.add_day(730, 5, hours=20, avg=150)
        self.add_scheduled_only_day(730, 6, 900)
        self.build()

        (impact,) = self.mart("mart_event_impact")
        self.assertEqual((impact["days_before"], impact["days_after"]),
                         (1, 1))
        self.assertEqual(float(impact["change_pct"]), 50.0)

    def test_only_like_days_are_compared(self):
        def full(appid, index, peak):
            # The scheduled reading differs, to show which one is compared.
            self.add_day(appid, index, peak=peak, scheduled=7)

        def changes(appid):
            row = self.trends(appid)[7]
            return [
                None if row[column] is None else float(row[column])
                for column in ("peak_change_pct_dod", "peak_change_pct_wow")
            ]

        # Days 0 and 6 against day 7, one game per pair.
        for index in (0, 6):
            full(730, index, 1000)
            self.add_scheduled_only_day(620, index, 1000)
            self.add_scheduled_only_day(570, index, 1000)
            self.add_day(427520, index, hours=5, peak=1000, scheduled=1000)

        full(730, 7, 1500)
        self.add_scheduled_only_day(620, 7, 1200)
        full(570, 7, 1500)
        full(427520, 7, 1500)
        # The day after 570 was an explorer: back to one count.
        self.add_scheduled_only_day(570, 8, 1000)
        self.build()

        self.assertEqual(changes(730), [50.0, 50.0])
        self.assertEqual(changes(620), [20.0, 20.0])
        self.assertEqual(changes(570), [None, None])
        self.assertEqual(changes(427520), [None, None])
        self.assertIsNone(self.trends(570)[8]["peak_change_pct_dod"])

    def test_one_count_outside_the_fixed_hour_is_a_partial_day(self):
        self.add_day(620, 0, hours=1)
        self.add_day(620, 1, hours=1)
        self.build()

        row = self.trends(620)[1]
        self.assertFalse(row["scheduled_only"])
        self.assertIsNone(row["peak_change_pct_dod"])

    def test_a_day_without_the_chart_is_not_an_exit(self):
        # On day 1 the chart failed: only direct counts, no rank anywhere.
        for index, rank in enumerate((5, None, 5, 5)):
            self.add_day(730, index, rank=rank)
            self.add_day(620, index, rank=rank if index < 3 else None)

        self.build()
        self.assertEqual(
            [row["exited_top100"] for row in self.trends(730).values()],
            [0, 0, 0, 0]
        )
        self.assertEqual(
            [row["entered_top100"] for row in self.trends(730).values()],
            [0, 0, 0, 0]
        )
        # With a chart on both days, leaving it is an exit.
        self.assertTrue(self.trends(620)[2]["exited_top100"])

    def test_engagement_uses_each_games_latest_day(self):
        self.add_day(730, 0, peak=500)
        self.add_day(730, 3, peak=700)
        self.add_day(620, 1, peak=90)
        self.build()
        self.assertEqual(
            {row["appid"]: (row["latest_day"], row["peak_players_latest_day"])
             for row in self.mart("mart_engagement")},
            {730: (FIRST_DAY + timedelta(days=3), 700),
             620: (FIRST_DAY + timedelta(days=1), 90)}
        )

    def test_marts_build_from_collected_data(self):
        self.seed_daily_players()
        oct_1 = datetime(2026, 10, 1, 18, 30)
        self.run_job("reviews_daily", now_fn=lambda: oct_1)
        self.run_job(
            "reviews_daily",
            {"steam_review_summary:730": review_summary(7100, 1000)},
            now_fn=lambda: oct_1 + timedelta(days=1)
        )

        # Player trends: one row per game per day.
        trends = {
            row["observation_date"]: row
            for row in self.mart(
                "mart_player_trends", "WHERE appid = 730"
            )
        }
        self.assertEqual(len(trends), DAYS)
        day_7 = trends[FIRST_DAY + timedelta(days=7)]
        expected_avg = sum(counter_strike_players(i) for i in range(1, 8)) / 7
        self.assertAlmostEqual(float(day_7["avg_players_7d"]), expected_avg, 1)
        self.assertAlmostEqual(
            float(day_7["peak_change_pct_dod"]),
            round(10_000 / counter_strike_players(6) * 100, 2)
        )
        self.assertAlmostEqual(
            float(day_7["peak_change_pct_wow"]),
            round(70_000 / counter_strike_players(0) * 100, 2)
        )
        self.assertEqual(day_7["days_in_top100"], 8)
        self.assertGreater(day_7["volatility_7d_pct"], 0)
        self.assertIsNone(trends[FIRST_DAY]["peak_change_pct_dod"])

        factorio = {
            row["observation_date"]: row
            for row in self.mart(
                "mart_player_trends", "WHERE appid = 427520"
            )
        }
        last_top100 = FIRST_DAY + timedelta(days=FACTORIO_TOP100_DAYS - 1)
        self.assertFalse(factorio[FIRST_DAY]["entered_top100"])
        self.assertTrue(factorio[last_top100]["exited_top100"])
        self.assertEqual(factorio[last_top100]["days_in_top100"], 5)
        self.assertEqual(
            sum(row["exited_top100"] for row in factorio.values()),
            1
        )

        # Review trends: new reviews and 30-day share from the histogram.
        (oct_2,) = self.mart(
            "mart_review_trends",
            "WHERE appid = 730 AND observation_date = '2026-10-02'"
        )
        self.assertEqual(oct_2["new_reviews"], 100)
        # The 30 days ending 2 Oct start on 3 Sep; the recorded buckets run
        # from 2 Sep to 1 Oct.
        recent = [
            bucket
            for bucket in json.loads(
                (FIXTURES / "review_histogram/730.json").read_text()
            )["results"]["recent"]
            if bucket["date"] >= calendar.timegm((2026, 9, 3, 0, 0, 0))
        ]
        up = sum(bucket["recommendations_up"] for bucket in recent)
        total = up + sum(bucket["recommendations_down"] for bucket in recent)
        self.assertEqual(float(oct_2["positive_share_30d"]),
                         round(up / total * 100, 2))
        self.assertEqual(oct_2["reviews_30d"], total)
        self.assertAlmostEqual(
            float(oct_2["sentiment_drift_points"]),
            float(oct_2["positive_share_30d"])
            - float(oct_2["positive_share_lifetime"]),
            places=2
        )

        # Price status from the recorded Store prices.
        (portal,) = self.mart("mart_price_status", "WHERE appid = 620")
        self.assertEqual(
            (portal["on_sale"], portal["discount_percent"],
             portal["lowest_price"], float(portal["above_lowest_pct"])),
            (1, 80, 199, 0.0)
        )

        # Catalog summaries from Store genres and release dates.
        (action,) = self.mart("mart_genre_summary", "WHERE genre = 'Action'")
        self.assertEqual(action["game_count"], 3)
        self.assertEqual(action["top100_games"], 1)
        self.assertEqual(
            action["top100_current_players"],
            counter_strike_players(DAYS - 1)
        )
        self.assertEqual(
            sorted(row["release_year"] for row in self.mart(
                "mart_release_year_summary"
            )),
            [2011, 2012, 2013, 2020]
        )
        (fps,) = self.mart("mart_tag_summary", "WHERE tag = 'FPS'")
        fps_votes = [
            json.loads(
                (FIXTURES / f"steamspy_appdetails/{appid}.json").read_text()
            )["tags"].get("FPS")
            for appid in (730, 620)
        ]
        self.assertEqual(fps["game_count"], 2)
        self.assertEqual(fps["total_votes"], sum(fps_votes))

        # Engagement: latest daily peak against estimated owners.
        (engagement,) = self.mart("mart_engagement", "WHERE appid = 730")
        self.assertEqual(
            engagement["peak_players_latest_day"],
            counter_strike_players(DAYS - 1)
        )
        self.assertAlmostEqual(
            float(engagement["rough_peak_to_owners_pct"]),
            round(counter_strike_players(DAYS - 1) / 75_000_000 * 100, 4)
        )

        # Event impact: the 30 Sep update, with 6 days before and 7 after.
        (impact,) = self.mart(
            "mart_event_impact", "WHERE gid = '1845383656379136'"
        )
        self.assertEqual((impact["days_before"], impact["days_after"]), (6, 7))
        before = sum(counter_strike_players(i) for i in range(0, 6)) / 6
        after = sum(counter_strike_players(i) for i in range(7, 14)) / 7
        self.assertAlmostEqual(
            float(impact["change_pct"]),
            round((round(after, 2) - round(before, 2)) / round(before, 2)
                  * 100, 2)
        )

        # Every mart test passes on this data.
        connection = get_connection()
        try:
            results = run_mart_tests(connection)
        finally:
            connection.close()

        failures = [row for row in results if row["status"] == "fail"]
        self.assertEqual(failures, [])

    def test_typical_peak_hour_is_in_prague_time_across_dst(self):
        # CEST (UTC+2): an 18:00 UTC peak is 20:00 in Prague.
        self.seed_hourly_day(date(2026, 10, 8), peak_utc_hour=18)
        self.build()
        (row,) = self.mart("mart_player_peak_hours", "WHERE appid = 730")
        self.assertEqual(row["typical_peak_hour_prague"], 20)

        # CET (UTC+1) after 25 Oct: the same UTC peak is 19:00 in Prague.
        self.seed_hourly_day(date(2026, 11, 3), peak_utc_hour=18)
        self.seed_hourly_day(date(2026, 11, 4), peak_utc_hour=18)
        self.build()
        (row,) = self.mart("mart_player_peak_hours", "WHERE appid = 730")
        self.assertEqual(
            (row["typical_peak_hour_prague"], row["days_with_that_peak_hour"],
             row["days_counted"]),
            (19, 2, 3)
        )

    def test_peak_hours_use_the_last_28_days(self):
        self.seed_hourly_day(date(2026, 10, 1), peak_utc_hour=10)
        self.build()
        self.assertEqual(self.count("mart_player_peak_hours"), 3)

        # 30 days later: one full day for 730, a single count for the others.
        with patch.dict(os.environ, {"PLAYER_HOURLY_RETENTION_DAYS": "3650"}):
            self.seed_hourly_day(date(2026, 10, 31), peak_utc_hour=18)

        self.execute(
            "DELETE FROM player_observations"
            " WHERE appid <> 730 AND collected_at >= '2026-10-31 07:00'"
        )
        self.execute(
            "UPDATE player_daily SET measured_hours = 1"
            " WHERE appid <> 730 AND observation_date = '2026-10-31'"
        )
        self.build()
        (row,) = self.mart("mart_player_peak_hours")
        self.assertEqual(
            (row["appid"], row["typical_peak_hour_prague"],
             row["days_counted"]),
            (730, 19, 1)
        )

    def test_rebuilding_is_idempotent(self):
        self.seed_daily_players()
        self.run_job("reviews_daily")
        self.build()
        counts = {mart: self.count(mart) for mart in MART_TESTS}
        checksums = self.checksums()

        self.assertEqual(self.build(), [])
        self.assertEqual(self.build(), [])

        self.assertEqual({mart: self.count(mart) for mart in MART_TESTS},
                         counts)
        self.assertEqual(self.checksums(), checksums)
        self.assertTrue(all(counts[mart] > 0 for mart in (
            "mart_player_trends", "mart_review_trends", "mart_price_status",
            "mart_genre_summary", "mart_event_impact"
        )))

    def test_a_value_out_of_range_fails_its_mart_test(self):
        self.build()
        self.execute(
            "UPDATE mart_price_status SET discount_percent = 150"
            " WHERE appid = 620"
        )
        connection = get_connection()

        try:
            results = run_mart_tests(connection)
        finally:
            connection.close()

        (failure,) = [row for row in results if row["status"] == "fail"]
        self.assertEqual(failure["check_name"], "mart_value_range")
        self.assertEqual(failure["target"],
                         "mart_price_status.discount_percent")
        self.assertEqual(failure["observed_value"], 1)

        # The next build replaces the bad row.
        self.build()
        (portal,) = self.mart("mart_price_status", "WHERE appid = 620")
        self.assertEqual(portal["discount_percent"], 80)


if __name__ == "__main__":
    unittest.main()
