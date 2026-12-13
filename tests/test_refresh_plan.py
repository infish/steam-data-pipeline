import unittest

from jobs.refresh import CATCH_UP_RUNS, lag_warnings, per_run, plan_slices


class RefreshPlanTests(unittest.TestCase):
    def test_slices_cover_the_catalog_within_the_refresh_days(self):
        # 5,045 games: details every 7 days, reviews daily, 24 runs a day.
        plan = plan_slices(5045, 7, 1, 15)
        self.assertEqual((plan.details, plan.reviews), (31, 211))
        self.assertGreaterEqual(31 * 24 * 7, 5045)
        self.assertGreaterEqual(211 * 24, 5045)

    def test_9769_games_keep_the_seven_day_cycle(self):
        plan = plan_slices(9769, 7, 1, 15)
        self.assertEqual((plan.details, plan.reviews), (59, 408))
        self.assertLessEqual(plan.details_cycle_days, 7)

    def test_each_api_is_capped_by_its_own_time_budget(self):
        plan = plan_slices(100_000, 7, 1, 15)
        self.assertEqual(plan.details, 281)   # floor(900 / 3.2)
        self.assertEqual(plan.reviews, 750)   # floor(900 / 1.2)

    def test_max_requests_caps_each_api_separately(self):
        plan = plan_slices(9769, 7, 1, 15, max_requests=300)
        self.assertEqual((plan.details, plan.reviews), (59, 300))

    def test_a_slipping_cycle_is_a_warning_with_the_projected_days(self):
        plan = plan_slices(100_000, 7, 1, 15)
        warnings = lag_warnings(plan, 7, 1)
        self.assertRegex(warnings[0],
                         r"Store details .* every 14\.8 days, target 7")
        self.assertIn("100,000 games need 596 a run, the run allows 281",
                      warnings[0])
        self.assertRegex(warnings[1], r"Review summaries .* target 1:")

    def test_a_max_requests_cap_that_slips_a_cycle_warns(self):
        # An old TrueNAS YAML with REFRESH_MAX_REQUESTS: "300".
        plan = plan_slices(9769, 7, 1, 15, max_requests=300)
        warnings = lag_warnings(plan, 7, 1)
        self.assertEqual(len(warnings), 1)
        self.assertRegex(warnings[0], r"^Review summaries refresh every 1\.4")

    def test_no_warning_when_on_target_or_switched_off(self):
        self.assertEqual(lag_warnings(plan_slices(9769, 7, 1, 15), 7, 1), [])
        self.assertEqual(lag_warnings(plan_slices(9769, 0, 0, 15), 0, 0), [])

    def test_zero_days_switches_a_slice_off(self):
        self.assertEqual(per_run(5045, 0), 0)
        plan = plan_slices(5045, 0, 1, 15)
        self.assertEqual((plan.details, plan.reviews), (0, 211))
        self.assertIsNone(plan.details_cycle_days)

    def test_overrides_replace_the_derived_counts(self):
        plan = plan_slices(4, 7, 1, 15, None, 120, 0)
        self.assertEqual((plan.details, plan.reviews), (120, 0))
        self.assertIsNone(plan.reviews_cycle_days)
        self.assertEqual(lag_warnings(plan, 7, 1), [])

    def test_overrides_are_still_capped(self):
        plan = plan_slices(4, 7, 1, 1, 30, 1000, 1000)
        self.assertEqual((plan.details, plan.reviews), (18, 30))

    # Catch-up (v1.5.3): overdue details are spread over CATCH_UP_RUNS runs.
    def test_overdue_details_are_spread_over_about_a_day(self):
        # Live numbers, 2026-12-13: 3,487 of 9,769 games older than 7 days.
        plan = plan_slices(9769, 7, 1, 15, details_overdue=3487)
        self.assertEqual(CATCH_UP_RUNS, 24)
        self.assertEqual(plan.details, 146)   # ceil(3,487 / 24)
        self.assertEqual(plan.reviews, 408)   # reviews are not affected

    def test_without_overdue_details_the_normal_slice_stays(self):
        plan = plan_slices(9769, 7, 1, 15, details_overdue=0)
        self.assertEqual(plan.details, 59)

    def test_a_small_backlog_never_lowers_the_normal_slice(self):
        plan = plan_slices(9769, 7, 1, 15, details_overdue=100)
        self.assertEqual(plan.details, 59)

    def test_the_catch_up_is_still_capped(self):
        plan = plan_slices(9769, 7, 1, 15, details_overdue=100_000)
        self.assertEqual(plan.details, 281)   # floor(900 / 3.2)
        plan = plan_slices(9769, 7, 1, 15, max_requests=300,
                           details_overdue=100_000)
        self.assertEqual(plan.details, 281)
        plan = plan_slices(9769, 7, 1, 15, max_requests=100,
                           details_overdue=100_000)
        self.assertEqual(plan.details, 100)

    def test_an_override_ignores_the_catch_up(self):
        plan = plan_slices(9769, 7, 1, 15, None, 40, None,
                           details_overdue=3487)
        self.assertEqual(plan.details, 40)

    def test_details_switched_off_stay_off_with_overdue_games(self):
        plan = plan_slices(9769, 0, 1, 15, details_overdue=3487)
        self.assertEqual(plan.details, 0)
        self.assertIsNone(plan.details_cycle_days)

    def test_the_cycle_follows_the_normal_slice_during_a_catch_up(self):
        # A boost is temporary: it must not hide a real slip, nor report
        # a shorter cycle than the steady pace gives.
        normal = plan_slices(9769, 7, 1, 15)
        boosted = plan_slices(9769, 7, 1, 15, details_overdue=3487)
        self.assertEqual(boosted.details_cycle_days,
                         normal.details_cycle_days)
        slipping = plan_slices(100_000, 7, 1, 15, details_overdue=50_000)
        self.assertRegex(lag_warnings(slipping, 7, 1)[0],
                         r"Store details refresh every 14\.8 days")

    def test_the_plan_says_when_it_is_catching_up(self):
        self.assertEqual(
            plan_slices(9769, 7, 1, 15, details_overdue=3487).details_catch_up,
            87,   # 146 - 59
        )
        self.assertEqual(plan_slices(9769, 7, 1, 15).details_catch_up, 0)

    def test_an_empty_catalog_asks_for_nothing(self):
        plan = plan_slices(0, 7, 1, 15)
        self.assertEqual(tuple(plan), (0, 0, None, None, 0, 0))
        self.assertEqual(lag_warnings(plan, 7, 1), [])


if __name__ == "__main__":
    unittest.main()
