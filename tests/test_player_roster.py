import unittest
from datetime import date

from jobs.player_roster import (
    Candidate,
    choose_core,
    choose_explorers,
    priority,
)


def scored(scores):
    """Candidates from {appid: score}, with that one reading each."""
    return [
        Candidate(appid, score, 1, (score,))
        for appid, score in scores.items()
    ]


def with_readings(appid, *readings):
    return Candidate(appid, max(readings), len(readings), readings)


class ChooseCoreTests(unittest.TestCase):
    def test_the_first_list_takes_the_highest_scores(self):
        self.assertEqual(
            choose_core(scored({1: 10, 2: 30, 3: 20}), [], 2), [2, 3]
        )

    def test_a_challenger_needs_ten_percent_more(self):
        for incumbent, challenger, expected in (
            (1000, 1099, 1),
            (1000, 1100, 2),
            (0, 1, 2),
            (0, 0, 1),
            # 10% more than 15 is 16.5: compared without rounding.
            (15, 16, 1),
            (15, 17, 2),
        ):
            with self.subTest(incumbent=incumbent, challenger=challenger):
                candidates = scored({1: incumbent, 2: challenger})
                self.assertEqual(choose_core(candidates, [1], 1), [expected])

    def test_without_a_margin_any_higher_score_wins(self):
        candidates = scored({1: 1000, 2: 1001})
        self.assertEqual(choose_core(candidates, [1], 1, 0), [2])
        self.assertEqual(
            choose_core(scored({2: 1000, 1: 1000}), [2], 1, 0), [2]
        )

    def test_vacancies_are_filled_before_any_swap(self):
        # 3 takes the free place, so only 4 is left to challenge 1 and 2.
        candidates = scored({1: 100, 2: 200, 3: 500, 4: 105})
        self.assertEqual(choose_core(candidates, [1, 2], 3), [3, 2, 1])

    def test_an_incumbent_without_a_reading_leaves_a_vacancy(self):
        # 105 is less than 10% above 100, but it takes the place of 9.
        candidates = scored({1: 100, 2: 105})
        self.assertEqual(choose_core(candidates, [1, 9], 2), [2, 1])

    def test_ties_prefer_the_lower_app_id(self):
        candidates = scored({7: 50, 5: 50, 6: 50})
        self.assertEqual(choose_core(candidates, [], 2), [5, 6])
        # Of two equal incumbents the higher app ID gives way.
        candidates = scored({1: 50, 2: 50, 9: 80})
        self.assertEqual(choose_core(candidates, [1, 2], 2), [9, 1])

    def test_several_swaps_happen_in_one_day(self):
        candidates = scored({1: 100, 2: 200, 3: 300, 4: 1000, 5: 900, 6: 310})
        self.assertEqual(choose_core(candidates, [1, 2, 3], 3), [4, 5, 3])

    def test_a_smaller_list_keeps_its_strongest_games(self):
        candidates = scored({1: 100, 2: 200, 3: 210})
        self.assertEqual(choose_core(candidates, [1, 2], 1), [2])
        self.assertEqual(choose_core(candidates, [1, 2], 0), [])


class PriorityTests(unittest.TestCase):
    def test_growth_compares_the_newest_reading_with_the_earlier_ones(self):
        self.assertEqual(priority(with_readings(1, 100, 100, 150)), 225)

    def test_growth_stays_between_one_and_two(self):
        self.assertEqual(priority(with_readings(1, 10, 10, 100)), 200)
        self.assertEqual(priority(with_readings(1, 100, 100, 10)), 100)

    def test_growth_needs_three_readings(self):
        self.assertEqual(priority(with_readings(1, 100, 200)), 200)

    def test_growth_from_zero(self):
        self.assertEqual(priority(with_readings(1, 0, 0, 0)), 0)
        self.assertEqual(priority(with_readings(1, 0, 0, 5)), 10)


class ChooseExplorersTests(unittest.TestCase):
    def test_never_monitored_games_first_then_the_longest_waiting(self):
        candidates = scored({1: 900, 2: 800, 3: 5, 4: 700})
        last = {
            1: date(2026, 10, 9), 2: date(2026, 10, 3), 4: date(2026, 10, 3),
        }
        self.assertEqual(
            choose_explorers(candidates, [], last, 4), [3, 2, 4, 1]
        )

    def test_a_core_game_is_never_chosen(self):
        self.assertEqual(
            choose_explorers(scored({1: 900, 2: 5}), [1], {}, 50), [2]
        )

    def test_equal_scores_put_the_growing_game_first(self):
        steady = with_readings(1, 100, 100, 100)
        growing = with_readings(2, 50, 50, 100)
        self.assertEqual(
            choose_explorers([steady, growing], [], {}, 1), [2]
        )

    def test_ties_prefer_the_lower_app_id(self):
        self.assertEqual(
            choose_explorers(scored({8: 5, 3: 5}), [], {}, 1), [3]
        )


if __name__ == "__main__":
    unittest.main()
