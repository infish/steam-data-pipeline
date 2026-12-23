import unittest
from datetime import datetime, timedelta

import dashboard_common
import requests
import streamlit as st
from ingest.replay import FIXTURE_DIR
from jobs.base import utc_now
import reprocess

from .base import IntegrationTestCase


PAGES = FIXTURE_DIR / "front_page"
WINTER_SALE = (PAGES / "winter_sale.html").read_bytes()
NO_EVENT = (PAGES / "no_event.html").read_bytes()
START = datetime(2026, 12, 17, 18, 7)


class StoreEventTests(IntegrationTestCase):
    def check_at(self, seen_at, page):
        return self.run_job("players_hourly", {"steam_front_page": page},
                            now_fn=lambda: seen_at)

    def events(self):
        return self.query("SELECT * FROM store_events ORDER BY event_id")

    def test_an_event_is_one_row_from_first_to_last_sight(self):
        self.check_at(START, WINTER_SALE)
        self.check_at(START + timedelta(hours=1), WINTER_SALE)

        (event,) = self.events()
        self.assertEqual(event["name"], "Steam Winter Sale")
        self.assertIn("page_bg_english.webp", event["art_url"])
        self.assertIn("page_bg_mobile_english.webp", event["art_mobile_url"])
        self.assertEqual(event["first_seen_at"], START)
        self.assertEqual(event["last_seen_at"], START + timedelta(hours=1))
        self.assertIsNone(event["ended_at"])

    def test_new_art_replaces_the_old(self):
        self.check_at(START, WINTER_SALE)
        self.check_at(START + timedelta(hours=1),
                      WINTER_SALE.replace(b"page_bg_english", b"night"))

        (event,) = self.events()
        self.assertIn("night.webp", event["art_url"])

    def test_a_page_without_the_event_ends_it(self):
        self.check_at(START, WINTER_SALE)
        self.check_at(START + timedelta(hours=1), NO_EVENT)
        self.check_at(START + timedelta(hours=2), NO_EVENT)

        (event,) = self.events()
        self.assertEqual(event["last_seen_at"], START)
        self.assertEqual(event["ended_at"], START + timedelta(hours=1))

    def test_an_event_missed_once_goes_on(self):
        for hour, page in enumerate((WINTER_SALE, NO_EVENT, WINTER_SALE)):
            self.check_at(START + timedelta(hours=hour), page)

        (event,) = self.events()
        self.assertEqual(event["first_seen_at"], START)
        self.assertIsNone(event["ended_at"])

    def test_the_next_event_ends_the_one_before(self):
        self.check_at(START, WINTER_SALE)
        self.check_at(START + timedelta(hours=1),
                      WINTER_SALE.replace(b"Winter", b"Spring"))

        winter, spring = self.events()
        self.assertEqual(winter["ended_at"], START + timedelta(hours=1))
        self.assertEqual(spring["name"], "Steam Spring Sale")
        self.assertIsNone(spring["ended_at"])

    def test_next_years_sale_is_a_new_event(self):
        self.check_at(START, WINTER_SALE)
        self.check_at(START + timedelta(days=364), WINTER_SALE)

        this_year, next_year = self.events()
        self.assertIsNotNone(this_year["ended_at"])
        self.assertEqual(next_year["first_seen_at"],
                         START + timedelta(days=364))

    def test_an_unreadable_page_warns_and_changes_nothing(self):
        self.check_at(START, WINTER_SALE)

        for hour, answer in enumerate((
            requests.ConnectionError("store down"),
            (503, b"Busy"),
            b"<html>Maintenance</html>",
        ), start=1):
            with self.assertLogs(level="WARNING"):
                run_id = self.check_at(START + timedelta(hours=hour), answer)

            run = self.run_row(run_id)
            self.assertEqual(run["status"], "SUCCESS")
            self.assertIn("Steam's front page", run["warning_message"])

        (event,) = self.events()
        self.assertEqual(event["last_seen_at"], START)
        self.assertIsNone(event["ended_at"])

    def test_reprocessing_an_old_run_leaves_events_alone(self):
        self.run_job("catalog_daily")
        old_run = self.check_at(START, WINTER_SALE)
        self.check_at(START + timedelta(hours=1), NO_EVENT)
        before = self.events()

        reprocess.reprocess_run(old_run)

        self.assertEqual(self.events(), before)

    def test_the_dashboard_shows_an_event_for_up_to_a_day_unseen(self):
        for hours_ago, shown in ((2, True), (23, True), (25, False)):
            with self.subTest(hours_ago=hours_ago):
                self.reset_tables()
                st.cache_data.clear()
                self.check_at(utc_now() - timedelta(hours=hours_ago),
                              WINTER_SALE)
                event = dashboard_common.current_event()
                self.assertEqual(event is not None, shown)

    def test_the_dashboard_shows_no_ended_event(self):
        st.cache_data.clear()
        self.check_at(utc_now() - timedelta(hours=2), WINTER_SALE)
        self.check_at(utc_now() - timedelta(hours=1), NO_EVENT)

        self.assertIsNone(dashboard_common.current_event())


if __name__ == "__main__":
    unittest.main()
