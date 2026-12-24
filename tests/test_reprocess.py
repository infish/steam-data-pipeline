import unittest

from reprocess import refuse_lost_rows


class RefuseLostRowsTests(unittest.TestCase):
    def test_the_same_or_more_games_are_accepted(self):
        refuse_lost_rows(
            42,
            {"review_observations": {620}, "review_reconciliation": set()},
            {"review_observations": {620, 730},
             "review_reconciliation": {620}}
        )

    def test_each_table_that_lost_games_is_named(self):
        with self.assertRaises(ValueError) as caught:
            refuse_lost_rows(
                42,
                {"review_observations": {730, 620, 570},
                 "review_reconciliation": {730}},
                {"review_observations": {570},
                 "review_reconciliation": set()}
            )

        self.assertEqual(
            str(caught.exception),
            "Run 42 was not changed: rebuilding it would lose rows"
            " (review_observations: apps 620, 730;"
            " review_reconciliation: apps 730). Its stored responses no"
            " longer match what the pipeline asks for."
        )

    def test_a_long_list_of_games_is_cut_at_ten(self):
        with self.assertRaisesRegex(
            ValueError, r"apps 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 and 3 more\)"
        ):
            refuse_lost_rows(
                42,
                {"player_observations": set(range(1, 14))},
                {"player_observations": set()}
            )


if __name__ == "__main__":
    unittest.main()
