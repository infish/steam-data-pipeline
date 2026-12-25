import calendar
import json
import os
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch

from api.steam_api import STEAM_CURRENT_PLAYERS_URL
from database.mysql_database import get_connection
from ingest.raw_store import request_hash
from quality.checks import player_coverage_checks

from .base import CANNED_RESPONSES, IntegrationTestCase


NOW = datetime(2026, 10, 12, 1, 0)


def at(moment):
    return lambda: moment


def chart(measured_at, players=1_500_000, field="concurrent_in_game"):
    return {
        "valve_top_concurrent": {
            "response": {
                "last_update": calendar.timegm(measured_at.timetuple()),
                "ranks": [{"rank": 1, "appid": 730, field: players}],
            }
        }
    }


class QualityIntegrationTests(IntegrationTestCase):
    def results(self, run_id, check_name=None):
        sql = "SELECT * FROM data_quality_results WHERE run_id = %s"
        params = [run_id]

        if check_name:
            sql += " AND check_name = %s"
            params.append(check_name)

        return {
            row["target"]: row
            for row in self.query(sql + " ORDER BY result_id", tuple(params))
        }

    def test_every_run_stores_its_check_results(self):
        run_id = self.run_job("catalog_daily", now_fn=at(NOW))

        rows = self.query(
            "SELECT check_name, COUNT(*) AS n FROM data_quality_results"
            " WHERE run_id = %s GROUP BY check_name",
            (run_id,)
        )
        checks = {row["check_name"]: row["n"] for row in rows}

        self.assertEqual(checks["freshness"], 8)
        self.assertIn("schema_drift", checks)
        self.assertIn("one_current_price_version", checks)
        # The Phase 16 mart tests are stored here too.
        self.assertIn("mart_unique_key", checks)
        self.assertIn("mart_not_empty", checks)

        freshness = self.results(run_id, "freshness")
        self.assertEqual(freshness["steamspy_all"]["status"], "pass")
        self.assertEqual(freshness["valve_top_concurrent"]["status"], "warn")
        self.assertEqual(
            freshness["valve_top_concurrent"]["observed_value"],
            "never fetched"
        )
        self.assertIsNone(self.run_row(run_id)["warning_message"])

    def test_stale_source_fails_freshness_after_any_job(self):
        self.run_job("catalog_daily", now_fn=at(NOW - timedelta(hours=3)))
        self.run_job("players_hourly", now_fn=at(NOW - timedelta(hours=3)))
        run_id = self.run_job("reviews_daily", now_fn=at(NOW))

        # Freshness is the watchdog: a reviews run notices that the players
        # job stopped...
        freshness = self.results(run_id, "freshness")
        chart_freshness = freshness["valve_top_concurrent"]
        self.assertEqual(chart_freshness["status"], "fail")
        self.assertEqual(chart_freshness["observed_value"], "3.0 h")
        self.assertEqual(freshness["steam_review_summary"]["status"], "pass")
        # ...but does not take the warning: the reviews run is fine.
        self.assertIsNone(self.run_row(run_id)["warning_message"])

    def test_a_job_runs_only_its_own_and_the_global_checks(self):
        self.run_job("catalog_daily", now_fn=at(NOW))
        self.execute(
            "UPDATE game_price_history SET is_current = FALSE,"
            " valid_to = valid_from WHERE appid = 620"
        )
        run_id = self.run_job("reviews_daily", now_fn=at(NOW))
        checks = {
            row["check_name"]
            for row in self.query(
                "SELECT DISTINCT check_name FROM data_quality_results"
                " WHERE run_id = %s",
                (run_id,)
            )
        }

        # The broken price history is the catalog job's to report.
        self.assertNotIn("one_current_price_version", checks)
        self.assertNotIn("catalog_games_have_developers", checks)
        self.assertIn("single_partial_month", checks)
        self.assertIn("no_stuck_runs", checks)
        self.assertEqual(len(self.results(run_id, "freshness")), 8)
        self.assertNotIn(
            "steamspy_all", self.results(run_id, "schema_drift")
        )
        self.assertIsNone(self.run_row(run_id)["warning_message"])

    def test_volume_outside_the_seven_day_median_warns(self):
        self.run_job("catalog_daily", now_fn=at(NOW - timedelta(days=9)))
        yesterday = NOW.replace(hour=0) - timedelta(days=1)

        # One players run (3 observations) a day for the week before...
        for days_ago in range(2, 9):
            moment = NOW.replace(hour=12) - timedelta(days=days_ago)
            self.run_job("players_hourly", chart(moment), now_fn=at(moment))

        # ...and three runs yesterday: three times the usual volume.
        for hour in (6, 12, 18):
            moment = yesterday.replace(hour=hour)
            self.run_job("players_hourly", chart(moment), now_fn=at(moment))

        run_id = self.run_job("players_hourly", now_fn=at(NOW))

        volume = self.results(run_id, "volume")["player_observations"]
        self.assertEqual(volume["status"], "warn")
        self.assertEqual(volume["observed_value"], "9 rows (+200.0%)")
        self.assertIn("median (3)", volume["threshold"])

        # The day is judged once: a later run today adds no second result.
        later = self.run_job(
            "players_hourly", now_fn=at(NOW + timedelta(hours=1))
        )
        self.assertNotIn("player_observations", self.results(later, "volume"))
        (count,) = self.query(
            "SELECT COUNT(*) AS n FROM data_quality_results"
            " WHERE check_name = 'volume' AND target = 'player_observations'"
            " AND details = %s",
            (f"UTC day {yesterday.date().isoformat()}",)
        )
        self.assertEqual(count["n"], 1)

    def test_unchanged_steamspy_values_are_reported_as_frozen(self):
        self.run_job("catalog_daily", now_fn=at(NOW - timedelta(days=2)))
        self.run_job("catalog_daily", now_fn=at(NOW - timedelta(days=1)))
        run_id = self.run_job("catalog_daily", now_fn=at(NOW))

        (staleness,) = self.results(
            run_id, "steamspy_unchanged_fields"
        ).values()
        # A frozen SteamSpy is reported, not a run failure: the pipeline
        # cannot fix it.
        self.assertEqual(staleness["status"], "warn")
        self.assertEqual(staleness["observed_value"], "100.0%")
        self.assertIn(
            "frozen since at least 2026-10-11", staleness["details"]
        )
        self.assertIsNone(self.run_row(run_id)["warning_message"])

        changed = {
            appid: {**row, "positive": row["positive"] + 1, "ccu": 1}
            for appid, row in CANNED_RESPONSES["steamspy_all"].items()
        }
        run_id = self.run_job(
            "catalog_daily",
            {"steamspy_all": changed},
            now_fn=at(NOW + timedelta(days=1))
        )
        (staleness,) = self.results(
            run_id, "steamspy_unchanged_fields"
        ).values()
        # SteamSpy updating again is noticed.
        self.assertEqual(staleness["status"], "pass")
        self.assertIn(
            "changing again after being frozen since 2026-10-11",
            staleness["details"]
        )

    @patch.dict(os.environ, {"STEAMSPY_PAGE_INTERVAL_DAYS": "7"})
    def test_weekly_pages_are_compared_with_the_previous_page_day(self):
        # As deployed: SteamSpy pages once a week, so the catalog run before
        # a page day has no snapshots to compare with.
        self.run_job("catalog_daily", now_fn=at(NOW - timedelta(days=7)))
        self.run_job("catalog_daily", now_fn=at(NOW - timedelta(days=6)))
        page_day = self.run_job("catalog_daily", now_fn=at(NOW))
        next_day = self.run_job(
            "catalog_daily", now_fn=at(NOW + timedelta(days=1))
        )

        for run_id in (page_day, next_day):
            (staleness,) = self.results(
                run_id, "steamspy_unchanged_fields"
            ).values()
            self.assertEqual(staleness["status"], "warn")
            self.assertEqual(staleness["observed_value"], "100.0%")

    def test_repeated_chart_payloads_warn_on_duplicate_rate(self):
        self.run_job("catalog_daily", now_fn=at(NOW - timedelta(hours=3)))
        frozen = chart(NOW - timedelta(hours=3))

        for hours_ago in (2, 1, 0):
            run_id = self.run_job(
                "players_hourly",
                frozen,
                now_fn=at(NOW - timedelta(hours=hours_ago))
            )

        duplicates = self.results(run_id, "raw_duplicate_rate")
        self.assertEqual(duplicates["valve_top_concurrent"]["status"], "warn")
        self.assertEqual(
            duplicates["valve_top_concurrent"]["observed_value"],
            "66.7% of 3"
        )
        # Repeats are normal for the daily leaderboard: information only.
        self.assertEqual(duplicates["valve_most_played"]["status"], "pass")

    def test_a_renamed_field_fails_schema_drift(self):
        self.run_job("catalog_daily", now_fn=at(NOW))
        run_id = self.run_job(
            "players_hourly",
            chart(NOW, field="players_in_game"),
            now_fn=at(NOW)
        )

        drift = self.results(run_id, "schema_drift")
        self.assertEqual(drift["valve_top_concurrent"]["status"], "fail")
        self.assertEqual(
            drift["valve_top_concurrent"]["details"],
            "response.ranks[].concurrent_in_game"
        )
        # SteamSpy payloads are checked after catalog runs, not here.
        self.assertNotIn("steamspy_all", drift)
        self.assertIn(
            "schema_drift failed on valve_top_concurrent",
            self.run_row(run_id)["warning_message"]
        )

    def test_one_incomplete_answer_among_complete_ones_passes(self):
        # The run's newest Store answer lacks "success" (as an odd game's
        # answer can); the run's other answers are complete, so the format
        # has not changed.
        run_id = self.run_catalog_and_refresh(
            {"store_appdetails:427520": {"427520": {}}}, now_fn=at(NOW)
        )

        drift = self.results(run_id, "schema_drift")["store_appdetails"]
        self.assertEqual(drift["status"], "pass")
        self.assertEqual(
            drift["details"], "1 newer answer(s) of the run incomplete"
        )

    def test_a_broken_invariant_fails_without_deleting_data(self):
        self.run_job("catalog_daily", now_fn=at(NOW))
        # An old day's rollup that cannot be right: minimum above peak.
        self.execute(
            "INSERT INTO player_daily (appid, observation_date,"
            " peak_players, avg_players, min_players, observation_count,"
            " updated_at) VALUES (730, '2026-10-01', 10, 20, 30, 1, %s)",
            (NOW,)
        )
        games = self.count("games")

        run_id = self.run_job("players_hourly", chart(NOW), now_fn=at(NOW))

        (invariant,) = self.results(
            run_id, "consistent_daily_rollup"
        ).values()
        self.assertEqual(invariant["status"], "fail")
        self.assertEqual(invariant["observed_value"], "1")
        self.assertIn(
            "consistent_daily_rollup failed on player_daily",
            self.run_row(run_id)["warning_message"]
        )
        # The broken row is reported, not deleted.
        (kept,) = self.query(
            "SELECT COUNT(*) AS n FROM player_daily"
            " WHERE observation_date = '2026-10-01'"
        )
        self.assertEqual(kept["n"], 1)
        self.assertEqual(self.count("games"), games)
        self.assertEqual(self.run_row(run_id)["status"], "SUCCESS")

    def test_a_scheduled_reading_outside_the_days_range_fails(self):
        self.run_job("catalog_daily", now_fn=at(NOW))
        # 40 cannot be one of a day's counts between 10 and 30; a day
        # without a scheduled reading is fine.
        for appid, scheduled in ((730, 40), (620, 30), (570, None)):
            self.execute(
                "INSERT INTO player_daily (appid, observation_date,"
                " peak_players, avg_players, min_players, observation_count,"
                " scheduled_players, updated_at)"
                " VALUES (%s, '2026-10-01', 30, 20, 10, 2, %s, %s)",
                (appid, scheduled, NOW)
            )

        run_id = self.run_job("players_hourly", chart(NOW), now_fn=at(NOW))

        (invariant,) = self.results(
            run_id, "scheduled_reading_in_range"
        ).values()
        self.assertEqual(invariant["status"], "fail")
        self.assertEqual(invariant["observed_value"], "1")

    def test_a_ranked_hourly_game_without_a_score_fails(self):
        self.run_job("catalog_daily", now_fn=at(NOW))
        # Only the second row is wrong: a chart game has no score, a core
        # game must have one.
        for appid, group, score, days in (
            (730, "core", 10, 7),
            (620, "core", None, 0),
            (570, "chart", None, 0),
        ):
            self.execute(
                "INSERT INTO player_hourly_roster (roster_date, appid,"
                " roster_group, score, coverage_days, created_at)"
                " VALUES (%s, %s, %s, %s, %s, %s)",
                (NOW.date(), appid, group, score, days, NOW)
            )

        run_id = self.run_job("player_counts_hourly", now_fn=at(NOW))

        (invariant,) = self.results(
            run_id, "ranked_hourly_games_have_a_score"
        ).values()
        self.assertEqual(invariant["status"], "fail")
        self.assertEqual(invariant["observed_value"], "1")


@patch.dict(os.environ, {"PLAYER_COUNTS_DAILY": "true"})
class PlayerCoverageTests(IntegrationTestCase):
    """The player_coverage check judges YESTERDAY's scheduled readings."""

    YESTERDAY = NOW.date() - timedelta(days=1)
    ALL = "all games"
    TOP = "500 most reviewed games"

    def add_games(self, appids, first_seen=NOW - timedelta(days=30)):
        self.insert_many(
            "INSERT INTO games (appid, name, first_seen_at, last_seen_at)"
            " VALUES (%s, 'Game', %s, %s)",
            [(appid, first_seen, first_seen) for appid in appids]
        )

    def add_readings(self, appids, players=5):
        """A day with a count; players None: none in the fixed hour."""
        self.insert_many(
            "INSERT INTO player_daily (appid, observation_date,"
            " peak_players, avg_players, min_players, observation_count,"
            " scheduled_players, updated_at)"
            " VALUES (%s, %s, 5, 5, 5, 1, %s, %s)",
            [(appid, self.YESTERDAY, players, NOW) for appid in appids]
        )

    def add_reviews(self, appids):
        run_id = self.execute(
            "INSERT INTO pipeline_runs (job_name, started_at, status)"
            " VALUES ('refresh_hourly', %s, 'SUCCESS')", (NOW,)
        )
        self.insert_many(
            "INSERT INTO review_observations (run_id, appid, collected_at,"
            " positive_reviews, negative_reviews, total_reviews)"
            " VALUES (%s, %s, %s, 100, 0, 100)",
            [(run_id, appid, NOW) for appid in appids]
        )

    def add_answer(self, appid, status, moment):
        params = {"appid": appid}
        self.execute(
            "INSERT INTO raw_api_responses (source, endpoint,"
            " request_params, request_params_hash, http_status, fetched_at)"
            " VALUES ('valve_current_players', %s, %s, %s, %s, %s)",
            (STEAM_CURRENT_PLAYERS_URL, json.dumps(params),
             request_hash(STEAM_CURRENT_PLAYERS_URL, params), status, moment)
        )

    def insert_many(self, sql, rows):
        connection = get_connection()

        try:
            connection.cursor().executemany(sql, rows)
            connection.commit()
        finally:
            connection.close()

    def coverage(self):
        connection = get_connection()

        try:
            return {
                row["target"]: row for row in player_coverage_checks(
                    connection.cursor(), NOW, "player_counts_hourly"
                )
            }
        finally:
            connection.close()

    def test_the_share_of_games_with_a_reading_decides_the_status(self):
        games = range(1, 101)
        self.add_games(games)
        # A game first seen during the day is not expected to have one.
        self.add_games([500], first_seen=NOW - timedelta(hours=5))
        # Counted that day, but not in its fixed hour.
        self.add_readings([100], players=None)
        self.add_readings(games[:79])
        self.assertEqual(self.coverage()[self.ALL]["status"], "fail")

        self.add_readings(games[79:96])
        result = self.coverage()[self.ALL]
        self.assertEqual(result["status"], "warn")
        self.assertEqual(result["observed_value"], "96.0% (96 of 100 games)")

        self.add_readings(games[96:97])
        self.assertEqual(self.coverage()[self.ALL]["status"], "pass")

    def test_a_gap_among_the_most_reviewed_games_fails_that_target(self):
        reviewed = range(10_001, 10_501)
        self.add_games(range(1, 5001))
        self.add_games(reviewed)
        self.add_reviews(reviewed)
        self.add_readings(range(1, 5001))
        self.add_readings(reviewed[:390])

        coverage = self.coverage()

        self.assertEqual(coverage[self.ALL]["status"], "pass")
        self.assertEqual(coverage[self.TOP]["status"], "fail")
        self.assertEqual(
            coverage[self.TOP]["observed_value"], "78.0% (390 of 500 games)"
        )

    def test_games_valve_has_no_count_for_are_left_out(self):
        self.add_games(range(1, 11))
        self.add_readings(range(1, 9))
        # 9: no count, latest answer. 10: it had none before, but answered
        # since, so its missing reading is a gap.
        self.add_answer(9, 200, NOW - timedelta(days=3))
        self.add_answer(9, 404, NOW - timedelta(days=2))
        self.add_answer(10, 404, NOW - timedelta(days=3))
        self.add_answer(10, 200, NOW - timedelta(days=2))
        # Refusals are not answers.
        self.add_answer(9, 429, NOW - timedelta(days=1))

        self.assertEqual(
            self.coverage()[self.ALL]["observed_value"],
            "88.8% (8 of 9 games)"
        )

    def test_a_day_is_judged_once_by_the_job_that_counts(self):
        self.add_games([730])
        results = [
            self.query(
                "SELECT target, status, details FROM data_quality_results"
                " WHERE run_id = %s AND check_name = 'player_coverage'"
                " ORDER BY target",
                (self.run_job(job, now_fn=at(NOW)),)
            )
            for job in ("players_hourly", "player_counts_hourly",
                        "player_counts_hourly")
        ]

        details = f"UTC day {self.YESTERDAY.isoformat()}"
        self.assertEqual(results, [
            [],
            [{"target": target, "status": "fail", "details": details}
             for target in (self.TOP, self.ALL)],
            [],
        ])

    def test_daily_counts_switched_off_give_no_result(self):
        self.add_games([730])

        with patch.dict(os.environ, {"PLAYER_COUNTS_DAILY": "false"}):
            self.assertEqual(self.coverage(), {})

    def test_an_empty_catalog_gives_no_result(self):
        self.assertEqual(self.coverage(), {})


if __name__ == "__main__":
    unittest.main()
