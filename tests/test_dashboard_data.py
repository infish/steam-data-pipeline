import unittest
from datetime import datetime, timedelta

import pandas as pd

from api.steam_api import API_INTERVALS
from dashboard_common import REQUEST_BUDGET, REQUEST_PERIODS
from dashboard_style import is_late
from dashboard_data import (
    attention_headline,
    attention_items,
    catalog_share_text,
    comparable_player_change,
    counted_once_a_day,
    exact_values,
    failed_step_name,
    hide_partial_averages,
    hourly_series,
    job_health,
    latest_share_text,
    latest_values_identical,
    no_price_label,
    percent_or_dash,
    price_steps,
    rank_moves,
    request_budget_usage,
    review_mood,
    source_label,
    top_movers,
    updates_by_game,
    weekly_pattern,
    with_missing_days,
)


def measurement(run_id, players, source=None, collected=None):
    return {
        "run_id": run_id,
        "collected_at": collected,
        "source_measured_at": source,
        "current_players": players,
    }


class HourlySeriesTests(unittest.TestCase):
    NOW = datetime(2026, 12, 25, 9, 30)

    def series(self, *rows, days=14):
        return hourly_series(
            pd.DataFrame(list(rows), columns=[
                "run_id", "collected_at", "source_measured_at",
                "current_players",
            ]),
            self.NOW, days=days,
        )

    def test_every_hour_has_a_row_and_a_missed_one_is_empty(self):
        series = self.series(
            measurement(1, 100, collected=datetime(2026, 12, 25, 7, 8)),
            measurement(2, 300, collected=datetime(2026, 12, 25, 9, 8)),
            days=1,
        )

        self.assertEqual(len(series), 25)
        self.assertEqual(series["current_players"].tail(3).fillna(-1).tolist(),
                         [100, -1, 300])
        self.assertEqual(
            series["measurement_time"].tail(3).tolist(),
            [datetime(2026, 12, 25, 7, 8), datetime(2026, 12, 25, 8),
             datetime(2026, 12, 25, 9, 8)],
        )

    def test_two_jobs_in_an_hour_leave_no_gap(self):
        # players_hourly at :07 and player_counts_hourly at :10 have runs of
        # their own; each hour has one point, wherever the count came from.
        series = self.series(
            measurement(1, 100, collected=datetime(2026, 12, 25, 7, 8)),
            measurement(4, 210, collected=datetime(2026, 12, 25, 8, 12)),
            measurement(3, 200, collected=datetime(2026, 12, 25, 8, 8)),
            measurement(6, 300, collected=datetime(2026, 12, 25, 9, 12)),
        )

        self.assertEqual(series["current_players"].tail(3).tolist(),
                         [100, 210, 300])

    def test_the_hour_is_when_valve_measured(self):
        series = self.series(measurement(
            1, 100, source=datetime(2026, 12, 25, 7, 59),
            collected=datetime(2026, 12, 25, 8, 7),
        ))

        self.assertEqual(series["current_players"].tail(3).fillna(-1).tolist(),
                         [100, -1, -1])

    def test_counts_older_than_the_window_are_left_out(self):
        series = self.series(
            measurement(1, 100, collected=datetime(2026, 12, 23, 9, 8)),
            days=1,
        )

        self.assertTrue(series["current_players"].isna().all())

    def test_a_game_without_counts_gives_only_gaps(self):
        self.assertTrue(self.series()["current_players"].isna().all())


def player_days(*days):
    """(measured_hours, scheduled_only) per day, oldest first."""
    return pd.DataFrame({
        "observation_date": pd.date_range("2026-12-01", periods=len(days)),
        "avg_players": [100.0] * len(days),
        "measured_hours": [hours for hours, _ in days],
        "scheduled_only": [int(only) for _, only in days],
    })


FULL, PARTIAL, SCHEDULED = (24, False), (5, False), (1, True)


class PartialDayTests(unittest.TestCase):
    def test_an_average_needs_20_measured_hours(self):
        shown = hide_partial_averages(player_days(
            (24, False), (20, False), (19, False), (1, True), (0, False)
        ))

        self.assertEqual(shown["avg_players"].fillna(-1).tolist(),
                         [100, 100, -1, -1, -1])

    def test_hiding_leaves_the_original_alone(self):
        daily = player_days(PARTIAL)
        hide_partial_averages(daily)

        self.assertEqual(daily["avg_players"].tolist(), [100])

    def test_four_of_the_last_seven_days_make_a_once_a_day_game(self):
        self.assertTrue(counted_once_a_day(player_days(
            *[FULL] * 10, *[SCHEDULED] * 4)))
        self.assertFalse(counted_once_a_day(player_days(
            *[SCHEDULED] * 10, *[FULL] * 4)))
        self.assertFalse(counted_once_a_day(player_days(
            *[FULL] * 10, *[SCHEDULED] * 3)))

    def test_one_day_as_an_explorer_changes_nothing(self):
        self.assertTrue(counted_once_a_day(player_days(
            *[SCHEDULED] * 5, FULL, SCHEDULED)))

    def test_a_game_without_days_is_not_a_once_a_day_game(self):
        self.assertFalse(counted_once_a_day(player_days()))


class MissingDaysTests(unittest.TestCase):
    def test_gap_days_become_nan_rows(self):
        daily = pd.DataFrame({
            "observation_date": [datetime(2026, 10, 1), datetime(2026, 10, 3)],
            "peak_players": [100, 300],
        })

        filled = with_missing_days(daily)

        self.assertEqual(len(filled), 3)
        self.assertTrue(pd.isna(filled.loc[1, "peak_players"]))
        self.assertEqual(filled.loc[2, "peak_players"], 300)


class PriceStepsTests(unittest.TestCase):
    def versions(self, *rows):
        return pd.DataFrame(
            rows,
            columns=["valid_from", "price_state", "currency", "final_price"]
        )

    def test_current_price_is_extended_and_cents_become_units(self):
        steps = price_steps(
            self.versions(
                (datetime(2026, 10, 1), "priced", "USD", 3500),
                (datetime(2026, 10, 5), "priced", "USD", 1750),
            ),
            datetime(2026, 10, 12)
        )

        self.assertEqual(list(steps["price"]), [35.0, 17.5, 17.5])
        self.assertEqual(steps["time"].iloc[-1], datetime(2026, 10, 12))

    def test_unpriced_and_other_currency_versions_break_the_line(self):
        steps = price_steps(
            self.versions(
                (datetime(2026, 10, 1), "priced", "GBP", 2500),
                (datetime(2026, 10, 2), "unavailable", None, None),
                (datetime(2026, 10, 3), "priced", "USD", 1999),
            ),
            datetime(2026, 10, 4)
        )

        self.assertTrue(pd.isna(steps["price"].iloc[0]))
        self.assertTrue(pd.isna(steps["price"].iloc[1]))
        self.assertEqual(steps["price"].iloc[2], 19.99)


class RequestBudgetTests(unittest.TestCase):
    def test_sums_sources_and_finds_the_busiest_window(self):
        budget = [{
            "budget": "Store",
            "sources": ("a", "b"),
            "planned": 100,
            "period_days": 1,
            "limit": "150 per 5 min",
            "window_limit": 150,
        }]

        usage = request_budget_usage(
            {"a": {1: 30, 7: 200}, "b": {1: 20}, "c": {1: 999}},
            {"a": {1: 10, 2: 20}, "b": {2: 5, 3: 15}},
            budget
        ).iloc[0]

        self.assertEqual(usage["requests"], 50)
        self.assertEqual(usage["period"], "24 h")
        self.assertEqual(usage["used_pct_of_plan"], 50.0)
        self.assertEqual(usage["busiest_5_min"], 25)
        self.assertTrue(usage["within_limit"])

    def test_a_weekly_source_is_judged_over_its_week(self):
        # The 5 SteamSpy pages arrive in one run a week: against a daily
        # plan of 1 they showed as 500% on page days (2026-11-28).
        (pages,) = [
            entry for entry in REQUEST_BUDGET
            if entry["budget"] == "SteamSpy request=all"
        ]

        usage = request_budget_usage(
            {"steamspy_all": {1: 5, 7: 5, 30: 20}}, {}, [pages]
        ).iloc[0]

        self.assertEqual(usage["period"], "7 days")
        self.assertEqual(usage["used_pct_of_plan"], 100.0)

    def test_every_budget_period_is_counted(self):
        self.assertTrue(all(
            entry["period_days"] in REQUEST_PERIODS for entry in REQUEST_BUDGET
        ))

    def test_every_source_counts_in_one_budget(self):
        sources = [
            source for entry in REQUEST_BUDGET for source in entry["sources"]
        ]

        self.assertEqual(len(sources), len(set(sources)))

    def test_player_counts_have_their_own_budget(self):
        # Counting every game once a day would hide the handful of other
        # Web API requests in one line.
        budgets = {
            source: entry
            for entry in REQUEST_BUDGET for source in entry["sources"]
        }

        players = budgets["valve_current_players"]
        self.assertEqual(players["sources"], ("valve_current_players",))
        self.assertEqual(players["planned"], 21_300)
        self.assertEqual(budgets["steam_news"]["planned"], 51)

    def test_paced_rates_fit_the_window_limits(self):
        # A paced API never exceeds 300 s / interval requests per window.
        limits = {
            entry["budget"]: entry["window_limit"] for entry in REQUEST_BUDGET
        }

        self.assertLessEqual(300 / API_INTERVALS["store"],
                             limits["Steam Store"])
        self.assertLessEqual(300 / API_INTERVALS["reviews"],
                             limits["Steam reviews"])



class LatestValuesIdenticalTests(unittest.TestCase):
    def test_three_equal_values(self):
        self.assertTrue(latest_values_identical([5, 7, 7, 7]))

    def test_gaps_are_skipped_not_counted_as_repeats(self):
        self.assertTrue(latest_values_identical([7, None, 7, float("nan"), 7]))
        self.assertFalse(latest_values_identical([None, None, None]))

    def test_any_change_or_too_few_values(self):
        self.assertFalse(latest_values_identical([7, 7, 8]))
        self.assertFalse(latest_values_identical([7, 7]))


class TrendsDataTests(unittest.TestCase):
    def test_weekly_pattern_averages_by_weekday_and_hour(self):
        times = pd.to_datetime([
            "2026-11-23 20:00", "2026-11-30 20:00", "2026-11-29 04:00",
        ]).tz_localize("Europe/Prague")
        pattern = weekly_pattern(pd.DataFrame(
            {"measured_at": times, "players": [100, 300, 50]}
        ))

        self.assertEqual(pattern.shape, (7, 24))
        self.assertEqual(pattern.loc[0, 20], 200)  # two Mondays at 20:00
        self.assertEqual(pattern.loc[6, 4], 50)    # Sunday 04:00
        self.assertTrue(pd.isna(pattern.loc[2, 12]))

    def test_rank_moves_finds_climbers_and_newcomers(self):
        moved, newcomers = rank_moves(pd.DataFrame({
            "name": ["up", "same", "new", "unranked"],
            "player_rank": [5, 7, 60, 90],
            "last_week_rank": [40, 7, 148, None],
        }))

        self.assertEqual(
            dict(zip(moved["name"], moved["places_moved"])),
            {"up": 35, "new": 88},
        )
        self.assertEqual(list(newcomers["name"]), ["new", "unranked"])

    def test_review_mood_compares_recent_with_lifetime(self):
        mood = review_mood(pd.DataFrame({
            "name": ["kinder", "few", "reclassified"],
            "positive_then": [900, 10, 500],
            "total_then": [1000, 20, 1000],
            "positive_now": [1090, 12, 400],
            "total_now": [1200, 25, 1200],
        }))

        (row,) = mood.itertuples()
        self.assertEqual(row.name, "kinder")
        self.assertEqual(row.new_reviews, 200)
        self.assertAlmostEqual(row.recent_share, 95.0)
        self.assertAlmostEqual(row.lifetime_share, 1090 / 1200 * 100)
        self.assertGreater(row.mood_points, 0)


class ReviewShareTextTests(unittest.TestCase):

    def test_percent_or_dash(self):
        self.assertEqual(percent_or_dash(None), "—")
        self.assertEqual(percent_or_dash(float("nan")), "—")
        self.assertEqual(percent_or_dash(pd.NA), "—")
        self.assertEqual(percent_or_dash(0.0), "0.0%")
        self.assertEqual(percent_or_dash(85.74), "85.7%")
        self.assertEqual(percent_or_dash(100), "100.0%")

    def test_only_a_free_game_is_called_free(self):
        self.assertEqual(no_price_label(1), "Free")
        for unknown_or_paid in (0, None, float("nan")):
            with self.subTest(is_free=unknown_or_paid):
                self.assertEqual(no_price_label(unknown_or_paid), "No price")

    def test_latest_share_text_without_reviews(self):
        self.assertEqual(latest_share_text(pd.DataFrame()), "—")

    def test_older_numeric_then_newer_null_shows_dash(self):
        reviews = pd.DataFrame({
            "observation_date": pd.to_datetime(["2026-12-17", "2026-12-18"]),
            "positive_share_lifetime": [85.0, None],
        })

        # Never the older 85.0%, never "nan%".
        self.assertEqual(latest_share_text(reviews), "—")

    def test_older_null_then_newer_numeric_shows_newer(self):
        reviews = pd.DataFrame({
            "observation_date": pd.to_datetime(["2026-12-17", "2026-12-18"]),
            "positive_share_lifetime": [None, 72.4],
        })

        self.assertEqual(latest_share_text(reviews), "72.4%")


def player_run(appids, players, measured_at):
    return pd.DataFrame({
        "appid": list(appids),
        "current_players": [players] * len(appids),
        "measured_at": [pd.Timestamp(measured_at)] * len(appids),
    })


TRACKED = (10, 20, 30)


class ComparablePlayerChangeTests(unittest.TestCase):

    def test_same_games_one_hour_apart(self):
        previous = player_run(range(100), 1000, "2026-12-19 10:00")
        latest = player_run(range(100), 1010, "2026-12-19 11:00")

        self.assertEqual(
            comparable_player_change(latest, previous), (1000, 100)
        )

    def test_chart_outage_gives_no_change(self):
        previous = player_run(range(100), 1000, "2026-12-19 10:00")
        latest = player_run(TRACKED, 1000, "2026-12-19 11:00")

        self.assertEqual(
            comparable_player_change(latest, previous), (None, 3)
        )

    def test_skipped_hours_give_no_change(self):
        previous = player_run(range(100), 1000, "2026-12-19 08:00")
        latest = player_run(range(100), 1010, "2026-12-19 11:00")

        change, _ = comparable_player_change(latest, previous)
        self.assertIsNone(change)

    def test_runs_too_close_give_no_change(self):
        previous = player_run(range(100), 1000, "2026-12-19 10:40")
        latest = player_run(range(100), 1010, "2026-12-19 11:00")

        change, _ = comparable_player_change(latest, previous)
        self.assertIsNone(change)

    def test_two_partial_runs_give_no_change(self):
        # Two chart outages in a row: identical 3-game runs overlap 100%.
        previous = player_run(TRACKED, 1000, "2026-12-19 10:00")
        latest = player_run(TRACKED, 1010, "2026-12-19 11:00")

        self.assertEqual(
            comparable_player_change(latest, previous), (None, 3)
        )

    def test_small_churn_is_compared_on_common_games(self):
        previous = player_run(range(100), 1000, "2026-12-19 10:00")
        latest = player_run(
            list(range(98)) + [500, 501], 1010, "2026-12-19 11:00"
        )

        self.assertEqual(
            comparable_player_change(latest, previous), (98 * 10, 98)
        )

    def test_no_previous_run(self):
        latest = player_run(range(100), 1010, "2026-12-19 11:00")
        empty = latest.iloc[0:0]

        self.assertEqual(comparable_player_change(latest, empty), (None, 0))


JOBS = ("catalog_daily", "players_hourly", "refresh_hourly", "reviews_daily")
HEALTH_NOW = datetime(2026, 12, 19, 12, 0)


def job_runs(rows):
    return pd.DataFrame(
        rows, columns=["job_name", "status", "warning_message", "finished_at"]
    )


def late_after_hours(limits):
    def late(job_name, finished_at, now):
        hours_ago = (now - finished_at).total_seconds() / 3600
        return hours_ago > limits[job_name]
    return late


LATE = late_after_hours({
    "catalog_daily": 36, "players_hourly": 1.5,
    "refresh_hourly": 1.5, "reviews_daily": 36,
})


class JobHealthTests(unittest.TestCase):

    def test_job_health_counts_missing_jobs(self):
        runs = job_runs([
            ("players_hourly", "SUCCESS", None, datetime(2026, 12, 19, 11, 30)),
        ])

        self.assertEqual(job_health(runs, JOBS, LATE, HEALTH_NOW), (1, 4))

    def test_job_health_without_runs(self):
        self.assertEqual(
            job_health(job_runs([]), JOBS, LATE, HEALTH_NOW), (0, 4)
        )

    def test_job_health_late_success_is_not_healthy(self):
        recent = datetime(2026, 12, 19, 11, 30)
        runs = job_runs([
            ("catalog_daily", "SUCCESS", None, datetime(2026, 12, 17, 20, 0)),
            ("players_hourly", "SUCCESS", None, recent),
            ("refresh_hourly", "SUCCESS", None, recent),
            ("reviews_daily", "SUCCESS", None, recent),
        ])

        self.assertEqual(job_health(runs, JOBS, LATE, HEALTH_NOW), (3, 4))

    def test_job_health_warning_is_not_healthy(self):
        recent = datetime(2026, 12, 19, 11, 30)
        runs = job_runs([
            ("catalog_daily", "SUCCESS", "x", recent),
            ("players_hourly", "SUCCESS", "", recent),
            ("refresh_hourly", "FAILED", None, recent),
            ("reviews_daily", "SUCCESS", None, recent),
        ])

        self.assertEqual(job_health(runs, JOBS, LATE, HEALTH_NOW), (2, 4))



ATTENTION_NOW = datetime(2026, 12, 19, 12, 0)


def attention_runs(rows):
    """rows: (job_name, status, finished hours before now, warning)."""
    return pd.DataFrame(
        [
            {
                "run_id": index + 1,
                "job_name": job,
                "status": status,
                "finished_at": ATTENTION_NOW - timedelta(hours=hours_ago),
                "warning_message": warning,
            }
            for index, (job, status, hours_ago, warning) in enumerate(rows)
        ],
        columns=[
            "run_id", "job_name", "status", "finished_at", "warning_message"
        ],
    )


def attention_checks(rows=()):
    """rows: (check_name, target, status, observed_value, threshold)."""
    return pd.DataFrame(
        [
            {
                "check_name": check, "target": target, "status": status,
                "observed_value": observed, "threshold": threshold,
                "details": None,
            }
            for check, target, status, observed, threshold in rows
        ],
        columns=[
            "check_name", "target", "status", "observed_value", "threshold",
            "details",
        ],
    )


HEALTHY_RUNS = [
    ("catalog_daily", "SUCCESS", 10 / 60, None),
    ("players_hourly", "SUCCESS", 10 / 60, None),
    ("refresh_hourly", "SUCCESS", 10 / 60, None),
    ("reviews_daily", "SUCCESS", 10 / 60, None),
]


class SourceLabelTests(unittest.TestCase):

    def test_source_label(self):
        self.assertEqual(source_label("steam_review_summary"),
                         "Review summaries")
        self.assertEqual(source_label("made_up"), "made_up")


class AttentionItemsTests(unittest.TestCase):

    def items(self, runs, checks=()):
        return attention_items(
            attention_runs(runs), attention_checks(checks), is_late,
            ATTENTION_NOW,
        )

    def test_attention_items_all_healthy(self):
        self.assertEqual(self.items(HEALTHY_RUNS, [
            ("freshness", "steam_review_summary", "pass", "2.0 h",
             "newest success younger than 36 h"),
        ]), [])

    def test_attention_items_late_job_and_overdue_source(self):
        runs = [
            run if run[0] != "reviews_daily"
            else ("reviews_daily", "SUCCESS", 39, None)
            for run in HEALTHY_RUNS
        ]
        items = self.items(runs, [
            ("freshness", "steam_review_summary", "fail", "39.0 h",
             "newest success younger than 36 h"),
        ])

        self.assertEqual([item["level"] for item in items],
                         ["late", "failing"])
        self.assertEqual(items[0]["title"], "`reviews_daily` is late")
        self.assertEqual(
            items[0]["detail"],
            "Last run finished 2 days ago. It should run every 24 h.",
        )
        self.assertIsNone(items[0]["source"])
        self.assertEqual(items[1]["title"], "Review summaries overdue")
        self.assertEqual(
            items[1]["detail"],
            "Newest data is 39.0 h old. Limit: newest success younger than "
            "36 h.",
        )
        self.assertEqual(items[1]["source"], "steam_review_summary")

    def test_attention_items_failed_and_late_job_listed_once_as_failed(self):
        runs = [
            run if run[0] != "players_hourly"
            else ("players_hourly", "FAILED", 3, "partial data")
            for run in HEALTHY_RUNS
        ]
        items = self.items(runs)

        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["level"], "failed")
        self.assertEqual(items[0]["title"], "`players_hourly` failed")

    def failed_catalog_run(self, error, step):
        runs = attention_runs(HEALTHY_RUNS)
        runs["error_message"] = None
        runs["failed_step"] = None
        failed = runs["job_name"] == "catalog_daily"
        runs.loc[failed, "status"] = "FAILED"
        runs.loc[failed, "run_id"] = 3311
        runs.loc[failed, "error_message"] = error
        runs.loc[failed, "failed_step"] = step
        return attention_items(runs, attention_checks(), is_late,
                               ATTENTION_NOW)

    def test_attention_items_failed_run_shows_step_and_error(self):
        items = self.failed_catalog_run(
            "1406 (22001): Data too long for column 'developer' at row 1428",
            "load_games",
        )

        self.assertEqual(len(items), 1)
        self.assertEqual(
            items[0]["detail"],
            "Run 3311 failed at `load_games`: 1406 (22001): Data too long "
            "for column 'developer' at row 1428. It finished 10 min ago.",
        )

    def test_attention_items_failed_run_long_error_is_shortened(self):
        items = self.failed_catalog_run("x" * 500 + "\nsecond line", None)

        detail = items[0]["detail"]
        self.assertTrue(detail.startswith("Run 3311 failed: xxx"))
        self.assertIn("x" * 150 + "…", detail)
        self.assertNotIn("x" * 201, detail)
        self.assertNotIn("second line", detail)
        self.assertTrue(detail.endswith("It finished 10 min ago."))

    def test_attention_items_failed_run_without_error_keeps_short_text(self):
        items = self.failed_catalog_run(None, None)

        self.assertEqual(items[0]["detail"],
                         "Run 3311 failed; it finished 10 min ago.")

    def test_attention_items_never_fetched_source_is_a_warning(self):
        items = self.items(HEALTHY_RUNS, [
            ("freshness", "store_prices", "warn", "never fetched",
             "newest success younger than 36 h"),
        ])

        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["level"], "warning")
        self.assertEqual(items[0]["title"], "Store prices never fetched")
        self.assertNotIn("overdue", items[0]["title"])

    def test_attention_items_run_warning(self):
        runs = [
            run if run[0] != "catalog_daily"
            else ("catalog_daily", "SUCCESS", 1, "3 games skipped")
            for run in HEALTHY_RUNS
        ]
        items = self.items(runs)

        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["level"], "warning")
        self.assertEqual(items[0]["title"],
                         "`catalog_daily` finished with warnings")
        self.assertEqual(items[0]["detail"], "3 games skipped")

    def test_attention_items_other_failing_check(self):
        items = self.items(HEALTHY_RUNS, [
            ("duplicate_rows", "raw_api_responses", "fail", "12", "0"),
        ])

        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["level"], "failing")
        self.assertEqual(items[0]["title"], "Check duplicate_rows failing")
        self.assertEqual(items[0]["detail"], "raw_api_responses")


def overdue(label, source):
    return {"level": "failing", "title": f"{label} overdue",
            "detail": "", "source": source}


def late(job):
    return {"level": "late", "title": f"`{job}` is late", "detail": "",
            "source": None}


class AttentionHeadlineTests(unittest.TestCase):

    def test_attention_headline_nothing_to_say(self):
        self.assertIsNone(attention_headline([]))

    def test_attention_headline_one_overdue_source_only(self):
        self.assertEqual(
            attention_headline([
                overdue("Review summaries", "steam_review_summary"),
            ]),
            "Review summaries overdue. Other data is fresh.",
        )

    def test_attention_headline_two_overdue_sources_and_a_late_job(self):
        self.assertEqual(
            attention_headline([
                late("reviews_daily"),
                overdue("Review summaries", "steam_review_summary"),
                overdue("Store prices", "store_prices"),
            ]),
            "Review summaries and Store prices overdue.",
        )

    def test_attention_headline_three_overdue_sources(self):
        self.assertEqual(
            attention_headline([
                overdue("Review summaries", "steam_review_summary"),
                overdue("Store prices", "store_prices"),
                overdue("Game updates", "steam_news"),
            ]),
            "Review summaries, Store prices and Game updates overdue. "
            "Other data is fresh.",
        )

    def test_attention_headline_counts_items_without_overdue_sources(self):
        self.assertEqual(attention_headline([late("reviews_daily")]),
                         "1 thing needs attention.")
        self.assertEqual(
            attention_headline([late("reviews_daily"),
                                late("players_hourly")]),
            "2 things need attention.",
        )


class CatalogShareTextTests(unittest.TestCase):

    def test_catalog_share_text(self):
        self.assertEqual(catalog_share_text(123, 1000),
                         "12.3% of the catalog")
        self.assertEqual(catalog_share_text(0, 1000), "0.0% of the catalog")

    def test_catalog_share_text_empty_catalog(self):
        self.assertEqual(catalog_share_text(0, 0), "—")
        self.assertEqual(catalog_share_text(None, None), "—")


def movers(prior_peaks, changes):
    return pd.DataFrame({
        "name": [f"Game {i}" for i in range(len(changes))],
        "peak_players": [5000] * len(changes),
        "prior_peak": prior_peaks,
        "peak_change_pct_wow": changes,
        "observation_date": ["2026-12-19"] * len(changes),
    })


class TopMoversTests(unittest.TestCase):

    def test_top_movers_drops_small_and_missing_prior_peaks(self):
        shown, compared = top_movers(movers(
            [50, 1999, 2000, 20000, None, 0],
            [3000, 500, 10, -40, 80, 90],
        ))

        self.assertEqual(list(shown["name"]), ["Game 3", "Game 2"])
        self.assertEqual(list(shown["peak_change_pct_wow"]), [-40, 10])
        self.assertEqual(compared, 2)

    def test_top_movers_keeps_the_largest_moves_up_to_the_limit(self):
        changes = [(-1) ** i * (i + 1) for i in range(20)]
        shown, compared = top_movers(movers([3000] * 20, changes), limit=15)

        self.assertEqual(len(shown), 15)
        self.assertEqual(compared, 20)
        self.assertEqual(
            sorted(shown["peak_change_pct_wow"].abs()), list(range(6, 21))
        )
        self.assertTrue(shown["peak_change_pct_wow"].is_monotonic_increasing)

    def test_top_movers_empty(self):
        shown, compared = top_movers(movers([], []))

        self.assertTrue(shown.empty)
        self.assertEqual(compared, 0)

    def test_top_movers_all_filtered_out(self):
        shown, compared = top_movers(movers([None, 0, 100], [5, 6, 7]))

        self.assertTrue(shown.empty)
        self.assertEqual(compared, 0)


class ExactValuesTests(unittest.TestCase):
    def test_keeps_renames_sorts_and_cuts(self):
        frame = pd.DataFrame({
            "name": ["Small", "Big", "Middle"],
            "peak_players": [10, 300, 200],
            "unused": [1, 2, 3],
        })

        table = exact_values(
            frame, {"name": "Game", "peak_players": "Peak"},
            sort_by="peak_players", limit=2,
        )

        self.assertEqual(list(table.columns), ["Game", "Peak"])
        self.assertEqual(table["Game"].tolist(), ["Big", "Middle"])
        self.assertEqual(list(table.index), [0, 1])

    def test_missing_day_is_kept_not_dropped(self):
        daily = pd.DataFrame({
            "observation_date": [pd.Timestamp("2026-12-01"),
                                 pd.Timestamp("2026-12-03")],
            "peak_players": [100, 300],
        })

        table = exact_values(
            with_missing_days(daily),
            {"observation_date": "UTC day", "peak_players": "Peak"},
            sort_by="observation_date",
        )

        self.assertEqual(len(table), 3)
        self.assertEqual(table["UTC day"].iloc[1], pd.Timestamp("2026-12-02"))
        self.assertTrue(pd.isna(table["Peak"].iloc[1]))

    def test_ascending_and_empty(self):
        frame = pd.DataFrame({"a": [2, 1]})

        self.assertEqual(
            exact_values(frame, {"a": "A"}, "a", ascending=True)["A"]
            .tolist(), [1, 2])
        self.assertTrue(exact_values(frame.iloc[0:0], {"a": "A"}, "a").empty)


class FailedStepNameTests(unittest.TestCase):

    def steps(self, rows):
        return pd.DataFrame(rows, columns=["position", "step", "status"])

    def test_innermost_failed_step_is_named(self):
        self.assertEqual(failed_step_name(self.steps([
            (0, "setup", "ok"),
            (1, "job", "failed"),
            (2, "fetch_catalog", "ok"),
            (3, "load_games", "failed"),
        ])), "load_games")

    def test_no_failed_step_gives_none(self):
        self.assertIsNone(failed_step_name(self.steps([
            (0, "setup", "ok"), (1, "job", "ok"),
        ])))


class UpdatesByGameTests(unittest.TestCase):
    def events(self, *rows):
        return pd.DataFrame(
            rows, columns=["appid", "event_time", "change_pct", "has_data"]
        ).assign(event_time=lambda f: pd.to_datetime(f["event_time"]))

    def test_games_by_biggest_change_and_updates_newest_first(self):
        updates = updates_by_game(self.events(
            (1, "2026-10-01", 1.0, 1),
            (2, "2026-10-05", 4.0, 1),
            (1, "2026-11-01", -9.0, 1),
            (1, "2026-12-01", 2.0, 1),
        ))

        self.assertEqual(updates["appid"].tolist(), [1, 1, 1, 2])
        self.assertEqual(updates["change_pct"].tolist(),
                         [2.0, -9.0, 1.0, 4.0])

    def test_close_updates_of_one_game_are_crowded(self):
        # 1 Dec 23:00 and 8 Dec 01:00 are 7 UTC days apart: the later one
        # falls on the last day compared. 16 Dec is 8 days from 8 Dec.
        updates = updates_by_game(self.events(
            (1, "2026-12-01 23:00", 1.0, 1),
            (1, "2026-12-08 01:00", 1.0, 1),
            (1, "2026-12-16 00:00", 1.0, 1),
            (2, "2026-12-16 00:00", 1.0, 1),
        ))

        self.assertEqual(
            updates.sort_values(["appid", "event_time"])["crowded"].tolist(),
            [True, True, False, False],
        )

    def test_an_update_without_data_still_crowds_its_neighbour(self):
        updates = updates_by_game(self.events(
            (1, "2026-12-01", 1.0, 1),
            (1, "2026-12-03", None, 0),
        ))

        self.assertEqual(updates["crowded"].tolist(), [True])


if __name__ == "__main__":
    unittest.main()
