import unittest

from jobs.refresh import CATCH_UP_SHARE, lag_warnings, per_run, plan_slices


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

    # Catch-up (v1.5.4): on top of the normal slice, each run fetches
    # 1/CATCH_UP_SHARE of the overdue games (v1.5.3 took the larger of the
    # two, which stalled near 59 x 24 = 1,416 overdue games).
    def test_overdue_details_are_added_to_the_normal_slice(self):
        self.assertEqual(CATCH_UP_SHARE, 8)
        plan = plan_slices(9769, 7, 1, 15, details_overdue=1000)
        self.assertEqual(plan.details, 184)   # 59 + ceil(1,000 / 8)
        self.assertEqual(plan.reviews, 408)   # reviews are not affected

    def test_a_large_backlog_runs_at_the_time_budget(self):
        # Live numbers, 2026-12-14: 2,243 of 9,769 games older than 7 days.
        plan = plan_slices(9769, 7, 1, 15, details_overdue=2243)
        self.assertEqual(plan.details, 281)   # 59 + 281, capped

    def test_without_overdue_details_the_normal_slice_stays(self):
        plan = plan_slices(9769, 7, 1, 15, details_overdue=0)
        self.assertEqual(plan.details, 59)

    def test_a_small_backlog_still_adds_to_the_normal_slice(self):
        plan = plan_slices(9769, 7, 1, 15, details_overdue=100)
        self.assertEqual(plan.details, 72)    # 59 + ceil(100 / 8)
        plan = plan_slices(9769, 7, 1, 15, details_overdue=1)
        self.assertEqual(plan.details, 60)

    def test_the_backlog_clears_within_about_a_day(self):
        # The normal slice keeps pace with games turning 7 days old, so
        # each run shrinks the backlog by its extra games.
        overdue, runs = 2243, 0

        while overdue * 100 > 9769:   # the check warns above 1%
            plan = plan_slices(9769, 7, 1, 15, details_overdue=overdue)
            overdue -= plan.details_catch_up
            runs += 1

        self.assertLessEqual(runs, 24)

        while overdue:
            plan = plan_slices(9769, 7, 1, 15, details_overdue=overdue)
            overdue -= plan.details_catch_up
            runs += 1

        self.assertLessEqual(runs, 48)   # and reaches zero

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
            plan_slices(9769, 7, 1, 15, details_overdue=1000).details_catch_up,
            125,   # 184 - 59
        )
        self.assertEqual(plan_slices(9769, 7, 1, 15).details_catch_up, 0)

    def test_an_empty_catalog_asks_for_nothing(self):
        plan = plan_slices(0, 7, 1, 15)
        self.assertEqual(tuple(plan), (0, 0, None, None, 0, 0))
        self.assertEqual(lag_warnings(plan, 7, 1), [])


if __name__ == "__main__":
    unittest.main()
