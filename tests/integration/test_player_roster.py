import importlib.util
import os
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from database.mysql_database import get_connection
from jobs.player_roster import chart_games, todays_roster

from .base import IntegrationTestCase, current_players
from .test_player_counts import games_at


spec = importlib.util.spec_from_file_location(
    "player_roster_report",
    Path(__file__).parents[2] / "scripts" / "player_roster_report.py"
)
roster_report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(roster_report)

JOB = "player_counts_hourly"
DAY = datetime(2026, 10, 10)
REFUSED = (429, {"error": "slow down"})


class PlayerRosterTestCase(IntegrationTestCase):
    def set_env(self, **values):
        settings = patch.dict(os.environ, values)
        settings.start()
        self.addCleanup(settings.stop)

    def add_games(self, *appids):
        for appid in appids:
            self.execute(
                "INSERT INTO games (appid, name, first_seen_at, last_seen_at)"
                " VALUES (%s, %s, %s, %s)",
                (appid, f"Game {appid}", DAY - timedelta(days=60), DAY)
            )

    def add_day(self, appid, days_ago, scheduled, peak=None, rank=None,
                hours=1):
        """A player_daily row that many days before DAY."""
        peak = max(peak or 0, scheduled or 0)
        self.execute(
            "INSERT INTO player_daily (appid, observation_date, peak_players,"
            " avg_players, min_players, observation_count, measured_hours,"
            " scheduled_players, best_rank, updated_at)"
            " VALUES (%s, %s, %s, 0, 0, 1, %s, %s, %s, %s)",
            (appid, DAY.date() - timedelta(days=days_ago), peak, hours,
             scheduled, rank, DAY)
        )

    def choose(self, hourly, explore, days_later=0):
        """todays_roster on DAY (or later), as a run would call it."""
        connection = get_connection()
        now = DAY + timedelta(days=days_later, hours=3)

        try:
            appids = todays_roster(
                connection.cursor(), now.date(), hourly, explore, now
            )
            connection.commit()
            return appids
        finally:
            connection.close()

    def saved(self, days_later=0):
        """{appid: (group, score, coverage_days)} of a day's saved list."""
        return {
            row["appid"]: (
                row["roster_group"], row["score"], row["coverage_days"]
            )
            for row in self.query(
                "SELECT * FROM player_hourly_roster WHERE roster_date = %s",
                (DAY.date() + timedelta(days=days_later),)
            )
        }


class PlayerRosterIntegrationTests(PlayerRosterTestCase):
    # ---- The ranking ------------------------------------------------------

    def test_extra_readings_do_not_improve_a_rank(self):
        # Two games with the same fixed hour; A's evening is its peak.
        hour = 9
        a, b = games_at(hour, 2)
        self.add_games(a, b)
        self.set_env(PLAYER_COUNTS_DAILY="true")
        yesterday = DAY - timedelta(days=1)

        self.run_job(JOB, {
            f"valve_current_players:{a}": current_players(1000),
            f"valve_current_players:{b}": current_players(1200),
        }, now_fn=lambda: yesterday.replace(hour=hour, minute=10))
        evening = self.run_job("players_hourly", {
            "valve_top_concurrent": {"response": {
                "last_update": int(
                    (yesterday.replace(hour=20) - datetime(1970, 1, 1))
                    .total_seconds()
                ),
                "ranks": [
                    {"rank": 1, "appid": a, "concurrent_in_game": 2500},
                ],
            }},
        }, now_fn=lambda: yesterday.replace(hour=20, minute=7))

        self.assertIsNotNone(evening)
        (day,) = self.query(
            "SELECT * FROM player_daily WHERE appid = %s", (a,)
        )
        self.assertEqual(day["peak_players"], 2500)
        self.assertEqual(self.choose(1, 0), [b])
        self.assertEqual(self.saved(), {b: ("core", 1200, 1)})

    def test_the_score_is_the_best_reading_of_seven_completed_days(self):
        self.add_games(1, 2, 3)
        self.add_day(1, 0, 9000)  # today is not a completed day
        self.add_day(1, 1, 10)
        self.add_day(1, 7, 40)
        self.add_day(1, 8, 9000)  # too long ago
        self.add_day(2, 1, 0)     # a counted zero is a reading
        self.add_day(3, 1, None, peak=5000)

        with patch("jobs.player_roster.RANKING_MIN_COVERAGE_PERCENT", 50):
            self.assertEqual(self.choose(10, 0), [1, 2])

        self.assertEqual(
            self.saved(), {1: ("core", 40, 2), 2: ("core", 0, 1)}
        )

    def test_explorers_follow_the_core_games_and_change_daily(self):
        self.add_games(1, 2, 3, 4)

        for appid, players in {1: 400, 2: 300, 3: 200, 4: 100}.items():
            self.add_day(appid, 1, players)

        self.assertEqual(self.choose(3, 1), [1, 2, 3])
        self.assertEqual(self.saved()[3][0], "explore")
        self.assertEqual(self.choose(3, 1, days_later=1), [1, 2, 4])

    # ---- One list a day ---------------------------------------------------

    def test_the_list_is_fixed_for_the_day(self):
        self.add_games(1, 2)
        self.add_day(1, 1, 100)
        self.add_day(2, 1, 50)

        self.assertEqual(self.choose(1, 0), [1])
        self.execute(
            "UPDATE player_daily SET scheduled_players = 900, peak_players ="
            " 900 WHERE appid = 2"
        )
        self.add_day(2, 0, 900)

        self.assertEqual(self.choose(1, 0), [1])
        self.assertEqual(self.choose(2, 0), [1])
        self.assertEqual(self.choose(1, 0, days_later=1), [2])

    def test_a_lower_hourly_number_applies_at_once(self):
        self.add_games(1, 2, 3)
        self.add_day(1, 1, 10)
        self.add_day(2, 1, 30)
        self.add_day(3, 1, 20)

        self.assertEqual(self.choose(3, 1), [2, 3, 1])
        self.assertEqual(self.choose(2, 1), [2, 3])
        self.assertEqual(self.choose(1, 1), [2])
        self.assertEqual(len(self.saved()), 3)

    def test_an_outage_keeps_the_previous_core(self):
        self.add_games(1, 2)
        self.add_day(1, 1, 1000)
        self.add_day(2, 1, 900)
        self.assertEqual(self.choose(1, 0), [1])

        # No list on the next two days; then 2 is ahead by less than 10%.
        self.add_day(1, -2, 1000)
        self.add_day(2, -2, 1050)
        self.assertEqual(self.choose(1, 0, days_later=3), [1])

    # ---- Before the catalog is sampled, and switched off ------------------

    def test_chart_games_are_used_until_the_catalog_is_sampled(self):
        catalog = list(range(1, 101))
        self.add_games(*catalog)

        for appid in catalog[:79]:
            self.add_day(appid, 1, 1000 + appid)

        # Coverage is judged by a single day, not by the days together.
        self.add_day(100, 2, 5, rank=2)
        self.add_day(99, 3, None, rank=1)

        self.assertEqual(self.choose(10, 2), [99, 100])
        self.assertEqual(
            self.saved(), {99: ("chart", None, 0), 100: ("chart", None, 1)}
        )
        # The saved list keeps its order when it is read again.
        self.assertEqual(self.choose(1, 2), [99])

        self.execute("DELETE FROM player_hourly_roster")
        self.add_day(80, 1, 1)
        self.choose(10, 2)
        groups = [group for group, _, _ in self.saved().values()]
        self.assertEqual(
            (groups.count("core"), groups.count("explore"), len(groups)),
            (8, 2, 10)
        )

    def test_chart_games_of_the_last_seven_full_days_best_rank_first(self):
        self.add_games(1, 2, 3, 4, 5, 6)
        self.add_day(1, 1, None, rank=50)
        self.add_day(1, 3, None, rank=40)
        self.add_day(3, 7, None, rank=2)
        self.add_day(2, 7, None, rank=2)
        self.add_day(4, 8, None, rank=1)  # too long ago
        self.add_day(5, 0, None, rank=1)  # today is not a full day
        self.add_day(6, 1, None)          # counted outside the chart
        connection = get_connection()

        try:
            cursor = connection.cursor()
            self.assertEqual(chart_games(cursor, DAY.date(), 500), [2, 3, 1])
            self.assertEqual(chart_games(cursor, DAY.date(), 2), [2, 3])
        finally:
            connection.close()

    def test_zero_hourly_games_turns_the_list_off(self):
        self.add_games(1)
        self.add_day(1, 1, 100, rank=1)

        self.assertEqual(self.choose(0, 50), [])
        self.assertEqual(self.saved(), {})
        # And on a day that has a list already.
        self.assertEqual(self.choose(5, 50), [1])
        self.assertEqual(self.choose(0, 50), [])

    def test_more_explorers_than_hourly_games_are_capped(self):
        self.add_games(1, 2, 3)

        for appid in (1, 2, 3):
            self.add_day(appid, 1, appid)

        self.assertEqual(self.choose(2, 50), [3, 2])
        self.assertEqual(
            {group for group, _, _ in self.saved().values()}, {"explore"}
        )

    # ---- In the job -------------------------------------------------------

    def test_the_job_asks_the_days_list_every_hour(self):
        core, explorer, other = games_at(9, 3)
        self.add_games(core, explorer, other)
        self.add_day(core, 1, 300)
        self.add_day(explorer, 1, 200)
        self.add_day(other, 1, 100)
        self.set_env(PLAYER_COUNTS_HOURLY_GAMES="2",
                     PLAYER_COUNTS_EXPLORE_GAMES="1")
        answers = {
            f"valve_current_players:{appid}": current_players(5)
            for appid in (core, explorer, other)
        }

        for hour in (3, 4):
            run_id = self.run_job(
                JOB, answers, now_fn=lambda: DAY.replace(hour=hour)
            )
            self.assertEqual(
                {row["appid"] for row in self.query(
                    "SELECT appid FROM player_observations WHERE run_id = %s",
                    (run_id,)
                )},
                {core, explorer}
            )

    def test_a_failed_run_keeps_the_list_it_made(self):
        self.add_games(1)
        self.add_day(1, 1, 300)
        self.set_env(PLAYER_COUNTS_HOURLY_GAMES="1")

        with self.assertLogs(level="ERROR"), self.assertRaises(RuntimeError):
            self.run_job(JOB, {"valve_current_players:1": REFUSED},
                         now_fn=lambda: DAY.replace(hour=0, minute=10))

        # Saved before the requests: the run holds no locks on games rows
        # while it waits for Valve.
        self.assertEqual(self.saved(), {1: ("explore", 300, 1)})


class RosterReportTests(PlayerRosterTestCase):
    def test_two_days_of_data(self):
        """Core size 2, one explorer; day 1 is 8 October, day 2 the 9th.

        Day 1: core 1 and 2, explorer 3. Before day 2, game 3 reads 1,050
        and game 4 reads 2,000: 4 replaces 2 (900); 3 beats only 1 (1,000)
        by less than 10%, so the margin holds it back.
        """
        self.add_games(1, 2, 3, 4)
        # days ago: 3 = the 7th, 2 = the 8th, 1 = the 9th.
        self.add_day(1, 3, 1000)
        self.add_day(2, 3, 900)
        self.add_day(3, 3, 800)
        self.add_day(4, 3, 100)
        self.choose(3, 1, days_later=-2)

        self.add_day(1, 2, 1000, peak=1500, hours=24)
        self.add_day(2, 2, 900, peak=1300, hours=24)
        # The explorer's reading is under the cutoff of 900, its peak above
        # both the cutoff and the weakest core peak.
        self.add_day(3, 2, 850, peak=1400, hours=24)
        self.add_day(4, 2, 2000)
        self.execute(
            "UPDATE player_daily SET scheduled_players = 1050"
            " WHERE appid = 3 AND observation_date = '2026-10-07'"
        )
        self.choose(3, 1, days_later=-1)
        self.add_day(1, 1, 1000)
        self.add_day(4, 1, 2000)

        run_id = self.execute(
            "INSERT INTO pipeline_runs (job_name, started_at, finished_at,"
            " status, measurements_loaded, warning_message) VALUES"
            " (%s, '2026-10-08 05:10', '2026-10-08 05:22', 'SUCCESS', 5,"
            " 'Player counts incomplete: 6 of 9 games answered (2 over the"
            " 900 limit, 1 failed)')",
            (JOB,)
        )

        for appid in range(7):
            self.execute(
                "INSERT INTO raw_api_responses (run_id, source, endpoint,"
                " request_params, request_params_hash, http_status,"
                " fetched_at) VALUES (%s, 'valve_current_players', 'x',"
                " '{}', %s, 200, '2026-10-08 05:11')",
                (run_id, str(appid))
            )

        self.execute(
            "INSERT INTO review_observations (run_id, appid, collected_at,"
            " positive_reviews, negative_reviews, total_reviews)"
            " VALUES (%s, 1, '2026-10-01', 9, 0, 9)", (run_id,)
        )

        connection = get_connection()

        try:
            with patch.object(
                roster_report, "POPULARITY_GROUPS",
                (("most reviewed game", 1), ("the rest", None))
            ):
                text = roster_report.report(connection.cursor(), DAY.date(), 7)
        finally:
            connection.close()

        for expected in (
            "Lists: 2 days (2026-10-08 to 2026-10-09), 2 ranked",
            # 1. Ranks
            "Saved scores that differ from the stored readings: 1 of 6",
            # 2. Margin
            "| 2026-10-09 | 1 | 2 | 1 |",
            # 3. Exploring
            "Different games explored: 1",
            "Peak above the lowest core score: 1 of 1",
            "Peak above the 5th percentile of the core games' peaks: 1 of 1",
            # 4. Coverage
            "| 2026-10-08 | 100% | 100% |",
            "| 2026-10-09 | 100% | 33% |",
            # 5. Cost
            "| 2026-10-08 | 1 | 0 | 6 of 9 | 3 | 2 | 7 | 12.0 |",
        ):
            self.assertIn(expected, text)

    def explored(self, core_hours, explorer_hours):
        """The exploring lines for one day: core games 1 and 2, explorer 3."""
        self.add_games(1, 2, 3)
        for appid, score in ((1, 1000), (2, 900), (3, 800)):
            self.add_day(appid, 2, score)
        self.choose(3, 1, days_later=-1)
        self.add_day(1, 1, 1000, peak=1500, hours=24)
        self.add_day(2, 1, 900, peak=1300, hours=core_hours)
        self.add_day(3, 1, 850, peak=1400, hours=explorer_hours)
        connection = get_connection()

        try:
            return roster_report.report(connection.cursor(), DAY.date(), 7)
        finally:
            connection.close()

    def test_an_explorer_without_a_full_day_is_not_judged(self):
        text = self.explored(core_hours=20, explorer_hours=19)

        self.assertIn("Peak above the lowest core score: 0 of 0", text)
        self.assertIn("core games' peaks: 0 of 0", text)

    def test_core_peaks_come_from_full_days(self):
        # Game 2's peak of 1,300 covers 5 hours, so 1,500 is the cutoff.
        text = self.explored(core_hours=5, explorer_hours=24)

        self.assertIn("core games' peaks: 0 of 1", text)


if __name__ == "__main__":
    unittest.main()
