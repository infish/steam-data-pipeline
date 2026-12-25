import calendar
import os
import unittest
import zlib
from dataclasses import replace
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import patch

from database.mysql_database import get_connection
from jobs.player_counts import (
    chart_games,
    counted_since,
    daily_games,
    plan_counts,
)
from jobs.registry import JOBS
from reprocess import reprocess_run

from .base import IntegrationTestCase, current_players


JOB = "player_counts_hourly"
DAY = datetime(2026, 10, 1)
REFUSED = (429, {"error": "slow down"})


def fixed_hour(appid):
    """The game's scheduled UTC hour, CRC32(appid) % 24 in SQL."""
    return zlib.crc32(str(appid).encode()) % 24


def games_at(hour, count):
    """The first `count` app IDs from 1000 up whose fixed hour is `hour`."""
    appids = (appid for appid in range(1000, 10_000)
              if fixed_hour(appid) == hour)
    return [next(appids) for _ in range(count)]


def answers(counts):
    """Canned answers: {appid: players, or a whole (status, payload)}."""
    return {
        f"valve_current_players:{appid}": (
            count if isinstance(count, tuple) else current_players(count)
        )
        for appid, count in counts.items()
    }


class PlanCountsTests(unittest.TestCase):
    def test_hourly_games_come_first_and_nothing_is_asked_twice(self):
        self.assertEqual(
            plan_counts([1, 2, 3], [3, 4, 5], {2}, 3), ([1, 3, 4], 1)
        )


class PlayerCountsIntegrationTests(IntegrationTestCase):
    def setUp(self):
        super().setUp()
        # The baseline switches the job's requests off; these tests ask for
        # the hour's daily games, and for hourly games where they say so.
        self.set_env(PLAYER_COUNTS_DAILY="true")

    def set_env(self, **values):
        settings = patch.dict(os.environ, values)
        settings.start()
        self.addCleanup(settings.stop)

    def add_games(self, *appids):
        for appid in appids:
            self.execute(
                "INSERT INTO games (appid, name, first_seen_at, last_seen_at)"
                " VALUES (%s, %s, %s, %s)",
                (appid, f"Game {appid}", DAY, DAY)
            )

    def add_ranked_day(self, appid, days_ago, rank):
        self.execute(
            "INSERT INTO player_daily (appid, observation_date, peak_players,"
            " avg_players, min_players, observation_count, best_rank,"
            " updated_at) VALUES (%s, %s, 1, 1, 1, 1, %s, %s)",
            (appid, DAY.date() - timedelta(days=days_ago), rank, DAY)
        )

    def ask(self, function, *args):
        connection = get_connection()

        try:
            return function(connection.cursor(), *args)
        finally:
            connection.close()

    def count_at(self, moment, counts, session=None):
        return self.run_job(JOB, answers(counts), now_fn=lambda: moment,
                            session=session)

    def loaded(self, run_id):
        return self.query(
            "SELECT * FROM player_observations WHERE run_id = %s"
            " ORDER BY appid",
            (run_id,)
        )

    def asked(self, run_id):
        return [
            int(row["appid"]) for row in self.query(
                "SELECT JSON_EXTRACT(request_params, '$.appid') AS appid"
                " FROM raw_api_responses WHERE run_id = %s"
                " AND source = 'valve_current_players' ORDER BY response_id",
                (run_id,)
            )
        ]

    # ---- Which games are asked --------------------------------------------

    def test_every_game_has_exactly_one_daily_hour(self):
        catalog = list(range(2000, 2060))
        self.add_games(*catalog)

        hours = [self.ask(daily_games, hour) for hour in range(24)]

        self.assertEqual(sorted(sum(hours, [])), catalog)
        self.assertTrue(all(
            fixed_hour(appid) == hour
            for hour, appids in enumerate(hours) for appid in appids
        ))

    def test_chart_games_of_the_last_seven_full_days_best_rank_first(self):
        self.add_games(1, 2, 3, 4, 5, 6)
        self.add_ranked_day(1, 1, 50)
        self.add_ranked_day(1, 3, 40)
        self.add_ranked_day(3, 7, 2)
        self.add_ranked_day(2, 7, 2)
        self.add_ranked_day(4, 8, 1)     # too long ago
        self.add_ranked_day(5, 0, 1)     # today is not a full day
        self.add_ranked_day(6, 1, None)  # counted outside the chart

        self.assertEqual(
            self.ask(chart_games, DAY.date(), 500), [2, 3, 1]
        )
        self.assertEqual(self.ask(chart_games, DAY.date(), 2), [2, 3])
        self.assertEqual(self.ask(chart_games, DAY.date(), 0), [])

    def test_a_count_belongs_to_the_hour_it_was_measured_in(self):
        self.add_games(730)
        hour = DAY.replace(hour=12)
        # Collected at 12:07, but Valve measured the chart at 11:58.
        self.run_job("players_hourly", {
            "valve_top_concurrent": {"response": {
                "last_update": calendar.timegm(
                    (hour - timedelta(minutes=2)).timetuple()
                ),
                "ranks": [
                    {"rank": 1, "appid": 730, "concurrent_in_game": 5},
                ],
            }},
        }, now_fn=lambda: hour.replace(minute=7))

        self.assertEqual(self.ask(counted_since, hour), set())
        self.assertEqual(
            self.ask(counted_since, hour - timedelta(hours=1)), {730}
        )

    def test_hourly_and_daily_games_can_be_switched_off(self):
        hour = 9
        daily, charted = games_at(hour, 1)[0], games_at(hour + 1, 1)[0]
        self.add_games(daily, charted)
        self.add_ranked_day(charted, 1, 10)
        moment = DAY.replace(hour=hour, minute=10)
        counts = {daily: 5, charted: 6}

        for hourly, daily_on, expected in (
            ("500", "true", [charted, daily]),
            ("500", "false", [charted]),
            ("0", "true", [daily]),
            ("0", "false", []),
        ):
            with self.subTest(hourly=hourly, daily=daily_on):
                self.set_env(PLAYER_COUNTS_HOURLY_GAMES=hourly,
                             PLAYER_COUNTS_DAILY=daily_on)
                self.execute("DELETE FROM player_observations")
                run_id = self.count_at(moment, counts)
                run = self.run_row(run_id)

                self.assertEqual(self.asked(run_id), expected)
                self.assertEqual(run["status"], "SUCCESS")
                self.assertIsNone(run["warning_message"])

    def test_games_in_the_chart_are_not_asked_again(self):
        moment = DAY.replace(hour=fixed_hour(730), minute=7)
        self.run_job("catalog_daily")
        self.run_job("players_hourly", {
            "valve_top_concurrent": {"response": {
                "last_update": calendar.timegm(moment.timetuple()),
                "ranks": [
                    {"rank": 1, "appid": 730, "concurrent_in_game": 900},
                ],
            }},
        }, now_fn=lambda: moment)

        run_id = self.count_at(moment.replace(minute=10), {730: 950})

        self.assertNotIn(730, self.asked(run_id))
        (row,) = self.query(
            "SELECT * FROM player_observations WHERE appid = 730"
        )
        self.assertEqual(row["current_players"], 900)

    def test_a_skipped_game_is_first_the_next_day(self):
        without_count, counted, skipped = games_at(9, 3)
        self.add_games(without_count, counted, skipped)
        counts = {
            without_count: (404, {"response": {"result": 42}}),
            counted: 20,
            skipped: 30,
        }

        with patch("jobs.player_counts.MAX_REQUESTS", 2):
            first = self.count_at(DAY.replace(hour=9, minute=10), counts)
            second = self.count_at(
                DAY.replace(day=2, hour=9, minute=10), counts
            )

        self.assertEqual(self.asked(first), [without_count, counted])
        self.assertEqual(
            self.run_row(first)["warning_message"],
            "Player counts incomplete: 2 of 3 games answered"
            " (1 over the 2 limit)"
        )
        self.assertEqual(self.asked(second), [skipped, without_count])

    def test_a_refused_game_is_asked_before_answered_ones_the_next_day(self):
        answered, refused = games_at(9, 2)
        self.add_games(answered, refused)
        first = self.count_at(DAY.replace(hour=9, minute=10),
                              {answered: 10, refused: REFUSED})
        second = self.count_at(DAY.replace(day=2, hour=9, minute=10),
                               {answered: 10, refused: 20})

        self.assertEqual(self.asked(first), [answered, refused])
        self.assertEqual(self.asked(second), [refused, answered])

    # ---- What a run stores and reports ------------------------------------

    def test_counts_are_stored_and_rolled_up(self):
        (appid,) = games_at(9, 1)
        self.add_games(appid)
        moment = DAY.replace(hour=9, minute=10)

        run_id = self.count_at(moment, {appid: 321})

        (row,) = self.loaded(run_id)
        self.assertEqual(row["current_players"], 321)
        self.assertEqual(row["collected_at"], moment)
        self.assertEqual(row["source"], "direct")
        self.assertIsNone(row["player_rank"])
        (day,) = self.query("SELECT * FROM player_daily")
        self.assertEqual(day["scheduled_players"], 321)
        self.assertEqual(day["measured_hours"], 1)
        run = self.run_row(run_id)
        self.assertEqual(run["rows_extracted"], 1)
        self.assertEqual(run["measurements_loaded"], 1)

    def test_a_run_across_the_hour_keeps_its_starting_hour(self):
        appids = games_at(9, 2)
        self.add_games(*appids)
        clock = SimpleNamespace(now=DAY.replace(hour=9, minute=55))
        session = self.session(answers(dict.fromkeys(appids, 7)))
        answer = session.get

        def slow_answer(*args, **kwargs):
            clock.now += timedelta(minutes=10)
            return answer(*args, **kwargs)

        with patch.object(session, "get", slow_answer):
            run_id = self.run_job(JOB, now_fn=lambda: clock.now,
                                  session=session)

        self.assertEqual(
            {row["collected_at"].hour for row in self.loaded(run_id)}, {9}
        )
        self.assertEqual(len(self.loaded(run_id)), 2)

    def test_a_game_without_a_count_is_not_a_warning(self):
        appid, without_count = games_at(9, 2)
        self.add_games(appid, without_count)

        with self.assertLogs(level="INFO") as logs:
            run_id = self.count_at(DAY.replace(hour=9, minute=10), {
                appid: 10,
                without_count: (404, {"response": {"result": 42}}),
            })

        self.assertEqual(
            [row["appid"] for row in self.loaded(run_id)], [appid]
        )
        run = self.run_row(run_id)
        self.assertEqual(run["status"], "SUCCESS")
        self.assertIsNone(run["warning_message"])
        self.assertIn("Valve has no player count for 1 game(s)",
                      "\n".join(logs.output))

    def test_refusals_after_some_counts_mark_the_run_incomplete(self):
        appids = games_at(9, 9)
        self.add_games(*appids)
        counts = {appid: REFUSED for appid in appids}
        counts.update({appids[0]: 10, appids[1]: 20})

        run_id = self.count_at(DAY.replace(hour=9, minute=10), counts)

        self.assertEqual(self.asked(run_id), appids[:7])
        self.assertEqual(
            [row["appid"] for row in self.loaded(run_id)], appids[:2]
        )
        run = self.run_row(run_id)
        self.assertEqual(run["status"], "SUCCESS")
        self.assertEqual(
            run["warning_message"].splitlines()[0],
            "Player counts incomplete: 2 of 9 games answered"
            " (2 not reached, 5 failed)"
        )

    def test_a_run_out_of_time_says_how_many_games_were_not_reached(self):
        self.add_games(*games_at(9, 2))
        out_of_time = replace(JOBS[JOB], time_limit_minutes=0)

        with patch.dict(JOBS, {JOB: out_of_time}):
            run_id = self.count_at(DAY.replace(hour=9, minute=10), {})

        run = self.run_row(run_id)
        self.assertEqual(run["status"], "SUCCESS")
        self.assertTrue(run["warning_message"].startswith(
            "Player counts incomplete: 0 of 2 games answered (2 not reached)"
        ))
        self.assertEqual(self.asked(run_id), [])

    def test_a_run_without_any_answer_fails(self):
        appids = games_at(9, 6)
        self.add_games(*appids)

        with self.assertLogs(level="ERROR"), \
                self.assertRaisesRegex(RuntimeError, "No game answered"):
            self.count_at(DAY.replace(hour=9, minute=10),
                          dict.fromkeys(appids, REFUSED))

        (run,) = self.query("SELECT * FROM pipeline_runs")
        self.assertEqual(run["status"], "FAILED")
        self.assertIn("429", run["error_message"])
        self.assertEqual(self.asked(run["run_id"]), appids[:5])

    def test_reprocessing_rebuilds_identical_rows(self):
        counted, without_count, failed, other_hour = (
            *games_at(9, 3), *games_at(10, 1)
        )
        self.add_games(counted, without_count, failed, other_hour)
        run_id = self.count_at(DAY.replace(hour=9, minute=10), {
            counted: 10,
            without_count: (404, {"response": {"result": 42}}),
            failed: (503, {"error": "busy"}),
        })

        def state():
            rows = self.query(
                "SELECT run_id, appid, collected_at, source_measured_at,"
                " current_players, player_rank, source"
                " FROM player_observations ORDER BY appid"
            )
            return (rows, self.query("SELECT * FROM player_daily"),
                    self.run_row(run_id))

        before = state()
        self.assertEqual(len(before[0]), 1)
        raw_count = self.count("raw_api_responses")

        for _ in range(2):
            reprocess_run(run_id)
            self.assertEqual(state(), before)

        self.assertEqual(self.count("raw_api_responses"), raw_count)

    def test_the_new_job_does_not_replace_the_latest_players_run(self):
        self.run_catalog_and_refresh()
        self.run_job("players_hourly")

        def figures():
            return [
                self.query(
                    f"SELECT {name}, top100_games, top100_current_players"
                    f" FROM mart_{name}_summary ORDER BY {name}"
                )
                for name in ("genre", "tag")
            ]

        before = figures()

        for rows in before:
            self.assertGreater(sum(row["top100_games"] for row in rows), 0)

        tomorrow = datetime.now().replace(
            hour=fixed_hour(570), minute=10
        ) + timedelta(days=1)
        run_id = self.count_at(tomorrow, {570: 1000})

        self.assertIn(570, [row["appid"] for row in self.loaded(run_id)])
        self.assertEqual(figures(), before)


if __name__ == "__main__":
    unittest.main()
