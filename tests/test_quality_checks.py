import json
import os
import re
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

from marts.tests import MART_TESTS
from jobs.registry import JOBS
from quality.checks import (
    EXPECTED_INTERVAL_HOURS,
    INVARIANTS,
    RAW_CHECKED_TABLES,
    REQUIRED_FIELDS,
    SOURCE_JOBS,
    VOLUME_TABLES,
    evaluate_freshness,
    evaluate_refresh_cycle,
    evaluate_staleness,
    evaluate_steamspy_size,
    evaluate_volume,
    missing_paths,
    refresh_cycle_checks,
    reported_by,
    result,
    runs_after,
    steamspy_size_checks,
)


ROOT = Path(__file__).parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "sources"
NOW = datetime(2026, 10, 12, 12, 0)

# One recorded response per source checked for schema drift.
FIXTURE_FOR_SOURCE = {
    "steamspy_all": "steamspy_all/page0_tracked.json",
    "steamspy_appdetails": "steamspy_appdetails/730.json",
    "valve_top_concurrent": "top_concurrent/all.json",
    "valve_most_played": "most_played/all.json",
    "valve_current_players": "current_players/730.json",
    "steam_review_summary": "review_summary/730.json",
    "steam_review_histogram": "review_histogram/730.json",
    "store_appdetails": "store_appdetails/730.json",
    "store_prices": "store_price_batch/batch.json",
    "steam_news": "news/730.json",
}


class FreshnessTests(unittest.TestCase):
    def test_within_one_and_a_half_intervals_passes(self):
        row = evaluate_freshness(
            "valve_top_concurrent", NOW - timedelta(minutes=80), NOW
        )
        self.assertEqual(row["status"], "pass")
        self.assertEqual(row["observed_value"], "1.33 h")

    def test_older_fails(self):
        row = evaluate_freshness(
            "store_prices", NOW - timedelta(hours=37), NOW
        )
        self.assertEqual(row["status"], "fail")
        self.assertEqual(row["threshold"], "newest success younger than 36 h")

    def test_the_steamspy_page_follows_its_fetch_interval(self):
        # Weekly by default (ADR 5): 1.5 weeks before it is stale.
        weekly = evaluate_freshness(
            "steamspy_all", NOW - timedelta(days=8), NOW
        )
        self.assertEqual(weekly["status"], "pass")
        self.assertEqual(
            weekly["threshold"], "newest success younger than 252 h"
        )

        with patch.dict(os.environ, {"STEAMSPY_PAGE_INTERVAL_DAYS": "1"}):
            daily = evaluate_freshness(
                "steamspy_all", NOW - timedelta(hours=37), NOW
            )

        self.assertEqual(daily["status"], "fail")

    def test_never_fetched_is_a_warning(self):
        row = evaluate_freshness("steam_news", None, NOW)
        self.assertEqual(
            (row["status"], row["observed_value"]),
            ("warn", "never fetched")
        )


class VolumeTests(unittest.TestCase):
    day = date(2026, 10, 11)

    def counts(self, today, history):
        counts = {
            self.day - timedelta(days=offset): value
            for offset, value in enumerate(history, start=1)
        }
        counts[self.day] = today
        return counts

    def test_within_thirty_percent_passes(self):
        row = evaluate_volume(
            "player_observations", self.day,
            self.counts(1300, [1000, 1100, 1200, 1000, 900, 1000, 1050])
        )
        self.assertEqual(row["status"], "pass")
        self.assertEqual(row["observed_value"], "1300 rows (+30.0%)")

    def test_outside_thirty_percent_warns(self):
        row = evaluate_volume(
            "player_observations", self.day,
            self.counts(500, [1000] * 7)
        )
        self.assertEqual(row["status"], "warn")

    def test_no_rows_fails(self):
        row = evaluate_volume(
            "player_observations", self.day,
            self.counts(0, [1000] * 7)
        )
        self.assertEqual(row["status"], "fail")

    def test_too_little_history_is_not_judged(self):
        self.assertIsNone(evaluate_volume(
            "player_observations", self.day,
            self.counts(500, [1000, 1000])
        ))


class StalenessTests(unittest.TestCase):
    def test_thresholds(self):
        # A frozen SteamSpy is reported, but never fails the run.
        self.assertEqual(evaluate_staleness(1000, 600)["status"], "pass")
        self.assertEqual(evaluate_staleness(1000, 960)["status"], "warn")
        self.assertEqual(evaluate_staleness(1000, 1000)["status"], "warn")

    def test_reports_since_when_steamspy_is_frozen(self):
        since = datetime(2026, 9, 1, 18, 0)

        frozen = evaluate_staleness(1000, 1000, since)
        back = evaluate_staleness(1000, 400, since)

        self.assertIn("frozen since at least 2026-09-01", frozen["details"])
        self.assertEqual(back["status"], "pass")
        self.assertIn(
            "changing again after being frozen since 2026-09-01",
            back["details"]
        )


class RefreshCycleTests(unittest.TestCase):
    def cursor(self, row):
        cursor = MagicMock()
        cursor.fetchall.return_value = [row]
        return cursor

    def test_within_the_cycle_passes(self):
        r = evaluate_refresh_cycle(9769, 50, 0, 7.1, 7)      # 0.5% late
        self.assertEqual(r["status"], "pass")
        self.assertEqual(r["check_name"], "details_refresh_cycle")
        self.assertEqual(r["target"], "game_details")
        self.assertEqual(r["job"], "refresh_hourly")
        self.assertEqual(
            r["observed_value"], "50 of 9,769 games (0.51%) older than 7 days"
        )

    def test_more_than_one_percent_late_warns(self):
        r = evaluate_refresh_cycle(9769, 3000, 0, 9.8, 7)
        self.assertEqual(r["status"], "warn")
        self.assertIn("oldest 9.8 days", r["details"])

    def test_more_than_one_percent_past_one_and_a_half_cycles_fails(self):
        r = evaluate_refresh_cycle(9769, 4000, 500, 11.2, 7)
        self.assertEqual(r["status"], "fail")
        self.assertIn("500 older than 10.5 days", r["details"])

    def test_one_stuck_game_does_not_warn(self):
        self.assertEqual(
            evaluate_refresh_cycle(9769, 1, 1, 40, 7)["status"], "pass"
        )

    def test_counts_games_against_the_cycle_from_one_query(self):
        oldest = NOW - timedelta(days=9, hours=19, minutes=12)
        cursor = self.cursor((9769, 3000, 0, oldest))

        (row,) = refresh_cycle_checks(cursor, NOW, "refresh_hourly")

        self.assertEqual(row["status"], "warn")
        self.assertIn("oldest 9.8 days", row["details"])
        params = cursor.execute.call_args[0][1]
        self.assertEqual(
            params, (NOW - timedelta(days=7), NOW - timedelta(days=10.5))
        )

    def test_switched_off_refresh_is_not_judged(self):
        cursor = self.cursor((9769, 3000, 0, NOW - timedelta(days=30)))

        with patch.dict(os.environ, {"DETAILS_REFRESH_DAYS": "0"}):
            self.assertEqual(refresh_cycle_checks(cursor, NOW), [])

        cursor.execute.assert_not_called()

    def test_runs_only_after_the_refresh_job(self):
        cursor = self.cursor((9769, 3000, 0, NOW - timedelta(days=30)))

        self.assertEqual(
            refresh_cycle_checks(cursor, NOW, "players_hourly"), []
        )
        cursor.execute.assert_not_called()
        # Reprocessing and tests (no job) run every check.
        self.assertEqual(len(refresh_cycle_checks(cursor, NOW)), 1)

    def test_no_details_yet_stores_no_result(self):
        cursor = self.cursor((0, None, None, None))

        self.assertEqual(
            refresh_cycle_checks(cursor, NOW, "refresh_hourly"), []
        )


class SteamSpySizeTests(unittest.TestCase):
    def cursor(self, rows):
        cursor = MagicMock()
        cursor.fetchall.return_value = rows
        return cursor

    def test_a_drop_of_more_than_twenty_percent_warns(self):
        r = evaluate_steamspy_size(2260, [3400, 3350, 3420, 2270], 5000)
        self.assertEqual(r["status"], "warn")        # median 3375, 67%
        self.assertIn("2,260 of 5,000 requested", r["details"])
        self.assertEqual(r["check_name"], "steamspy_snapshot_size")
        self.assertEqual(r["target"], "game_metric_snapshots")
        self.assertEqual(r["job"], "catalog_daily")
        self.assertEqual(
            r["observed_value"], "2,260 games (67% of the 4-week median)"
        )

    def test_a_steady_download_passes(self):
        r = evaluate_steamspy_size(3380, [3400, 3350, 3420], 5000)
        self.assertEqual(r["status"], "pass")

    def test_exactly_eighty_percent_passes(self):
        r = evaluate_steamspy_size(2700, [3375, 3375, 3375], 5000)
        self.assertEqual(r["status"], "pass")

    def test_too_little_history_is_not_judged(self):
        self.assertIsNone(evaluate_steamspy_size(2260, [3400, 3350], 5000))

    def test_counts_the_last_five_snapshot_runs(self):
        # Newest run first, as the query orders them.
        cursor = self.cursor(
            [(55, 2260), (48, 2270), (41, 3420), (34, 3350), (27, 3400)]
        )

        with patch.dict(os.environ, {"STEAMSPY_PAGES": "5"}):
            (row,) = steamspy_size_checks(cursor, NOW, "catalog_daily")

        self.assertEqual(row["status"], "warn")
        self.assertIn("2,260 of 5,000 requested", row["details"])
        self.assertIn("LIMIT 5", cursor.execute.call_args[0][0])

    def test_requested_follows_the_page_setting(self):
        cursor = self.cursor(
            [(55, 2900), (48, 3000), (41, 3000), (34, 3000)]
        )

        with patch.dict(os.environ, {"STEAMSPY_PAGES": "3"}):
            (row,) = steamspy_size_checks(cursor, NOW, "catalog_daily")

        self.assertEqual(row["status"], "pass")
        self.assertIn("2,900 of 3,000 requested", row["details"])

    def test_fewer_than_three_earlier_runs_stores_no_result(self):
        cursor = self.cursor([(55, 2260), (48, 3400), (41, 3350)])

        self.assertEqual(
            steamspy_size_checks(cursor, NOW, "catalog_daily"), []
        )

    def test_runs_only_after_the_catalog_job(self):
        cursor = self.cursor(
            [(55, 2260), (48, 3400), (41, 3350), (34, 3420)]
        )

        self.assertEqual(
            steamspy_size_checks(cursor, NOW, "refresh_hourly"), []
        )
        cursor.execute.assert_not_called()
        # Reprocessing and tests (no job) run every check.
        self.assertEqual(len(steamspy_size_checks(cursor, NOW)), 1)


class SchemaDriftTests(unittest.TestCase):
    def test_paths(self):
        payload = {"a": {"items": [{"x": 1}, {"x": 2, "y": 3}]},
                   "map": {"1": {"ok": 1}, "2": {}}}

        self.assertEqual(
            missing_paths(payload, [
                "a.items[].x", "a.items[].y", "map.*.ok", "b", "a.items"
            ]),
            ["a.items[].y", "map.*.ok", "b"]
        )

    def test_recorded_responses_have_every_required_field(self):
        self.assertEqual(sorted(FIXTURE_FOR_SOURCE), sorted(REQUIRED_FIELDS))

        for source, path in FIXTURE_FOR_SOURCE.items():
            with self.subTest(source=source):
                payload = json.loads((FIXTURES / path).read_text())
                self.assertEqual(
                    missing_paths(payload, REQUIRED_FIELDS[source]), []
                )

    def test_a_renamed_field_is_reported(self):
        payload = json.loads((FIXTURES / "top_concurrent/all.json").read_text())
        payload["response"]["ranks"][0]["players"] = (
            payload["response"]["ranks"][0].pop("concurrent_in_game")
        )

        self.assertEqual(
            missing_paths(payload, REQUIRED_FIELDS["valve_top_concurrent"]),
            ["response.ranks[].concurrent_in_game"]
        )


class CoverageTests(unittest.TestCase):
    def test_every_part_2_table_has_a_data_quality_check(self):
        created = set()

        for path in (ROOT / "db" / "migrations").glob("V*__*.sql"):
            version = int(path.name[1:].split("__")[0])

            if version >= 5:
                created |= set(re.findall(
                    r"CREATE TABLE (\w+)", path.read_text()
                ))

        covered = (
            set(VOLUME_TABLES)
            | RAW_CHECKED_TABLES
            | {target for _, target, _, _, _ in INVARIANTS}
            | set(MART_TESTS)
        )
        self.assertEqual(sorted(created - covered), [])
        self.assertTrue(set(EXPECTED_INTERVAL_HOURS) <= set(REQUIRED_FIELDS))


class OwnershipTests(unittest.TestCase):
    def test_every_check_belongs_to_a_job_or_to_none(self):
        owners = (
            {job for _, job in VOLUME_TABLES.values()}
            | {job for _, _, _, job, _ in INVARIANTS}
            | set(SOURCE_JOBS.values())
        )
        self.assertTrue(owners - {None} <= set(JOBS))
        self.assertTrue(
            set(EXPECTED_INTERVAL_HOURS) | set(REQUIRED_FIELDS)
            <= set(SOURCE_JOBS)
        )

    def test_a_job_runs_its_own_and_the_global_checks(self):
        self.assertTrue(runs_after("catalog_daily", "catalog_daily"))
        self.assertTrue(runs_after(None, "players_hourly"))
        self.assertFalse(runs_after("catalog_daily", "players_hourly"))
        # Reprocessing and tests run every check.
        self.assertTrue(runs_after("catalog_daily", None))

    def test_only_the_runs_own_failures_become_warnings(self):
        catalog_check = result(
            "catalog_games_have_developers", "game_developers", "fail", 3,
            "0 violating rows", job="catalog_daily"
        )
        stale_catalog = result(
            "freshness", "steamspy_all", "fail", "40 h", "< 36 h",
            job="catalog_daily"
        )
        stuck_runs = result(
            "no_stuck_runs", "pipeline_runs", "fail", 1, "0 violating rows"
        )

        self.assertTrue(reported_by(catalog_check, "catalog_daily"))
        self.assertFalse(reported_by(catalog_check, "players_hourly"))
        # Freshness runs after every job but warns only its own job's runs.
        self.assertFalse(reported_by(stale_catalog, "players_hourly"))
        self.assertTrue(reported_by(stale_catalog, "catalog_daily"))
        self.assertTrue(reported_by(stuck_runs, "reviews_daily"))


if __name__ == "__main__":
    unittest.main()
