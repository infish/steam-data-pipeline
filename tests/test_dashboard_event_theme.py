"""The current Steam event's art behind the dashboard pages."""

import unittest
from unittest.mock import patch

import pandas as pd
import streamlit as st
from streamlit.testing.v1 import AppTest

import dashboard_common
from dashboard_style import STEAM_BLUE_CSS, event_badge, event_css

ART = "https://shared.fastly.steamstatic.com/sales/page_bg.webp?t=1"
PHONE_ART = "https://shared.fastly.steamstatic.com/sales/page_bg_mobile.webp"
SALE = {"name": "Steam Winter Sale", "art_url": ART,
        "art_mobile_url": PHONE_ART}
PHONE = "@media (max-width: 700px)"
PAGES = ("0_Overview", "2_Market_explorer", "3_Pipeline_health",
         "4_SQL_explorer", "5_Trends")


class EventCssTests(unittest.TestCase):
    def test_no_event_is_deep_blue(self):
        self.assertEqual(event_css(None), STEAM_BLUE_CSS)
        self.assertEqual(event_css(None, sharp=True), STEAM_BLUE_CSS)

    def test_sharp_art_is_blurred_only_on_phones(self):
        wide, phone = event_css(SALE, sharp=True).split(PHONE)

        self.assertIn(f'url("{ART}")', wide)
        self.assertNotIn("blur(", wide)
        self.assertIn(f'url("{PHONE_ART}")', phone)
        self.assertIn("blur(", phone)

    def test_other_pages_get_only_the_colors(self):
        wide, _ = event_css(SALE).split(PHONE)

        self.assertIn(f'url("{ART}")', wide)
        self.assertIn("blur(", wide)

    def test_without_phone_art_phones_get_the_wide_art(self):
        for missing in (None, float("nan")):
            css = event_css({**SALE, "art_mobile_url": missing})

            self.assertIn(f'url("{ART}")', css.split(PHONE)[1])

    def test_only_steam_pictures_reach_the_css(self):
        for url in (
            'https://shared.fastly.steamstatic.com/a.webp"); } body { x: url("',
            "https://example.org/a.webp",
            "http://shared.fastly.steamstatic.com/a.webp",
            "https://shared.fastly.steamstatic.com/a.webp</style>",
        ):
            with self.subTest(url=url):
                self.assertEqual(event_css({**SALE, "art_url": url}),
                                 STEAM_BLUE_CSS)
                self.assertNotIn(
                    url, event_css({**SALE, "art_mobile_url": url})
                )

    def test_panels_hide_the_arts_lettering(self):
        # At the usual 92% bright letters show faintly through a chart.
        self.assertIn("rgba(13,13,13,.97)", event_css(SALE, sharp=True))
        self.assertIn("rgba(13,13,13,.92)", STEAM_BLUE_CSS)

    def test_leaves_no_placeholder_behind(self):
        self.assertNotIn("__", event_css(SALE) + event_css(SALE, sharp=True))

    def test_badge_shows_the_name_as_plain_text(self):
        self.assertIn("Steam Winter Sale is on", event_badge(SALE))
        self.assertIn(r"Fest\: \[x\]\(y\)",
                      event_badge({**SALE, "name": "Fest: [x](y)"}))


class EventPagesTests(unittest.TestCase):
    def setUp(self):
        st.cache_data.clear()

    def run_page(self, name, events):
        def read_sql(query, params=()):
            if "store_events" in query:
                if isinstance(events, Exception):
                    raise events
                return events
            return pd.DataFrame()

        with patch.object(dashboard_common, "read_sql", read_sql), \
                patch.object(st, "page_link", lambda *a, **k: None):
            return AppTest.from_file(
                f"../src/dashboard_pages/{name}.py", default_timeout=30
            ).run()

    def backdrops(self, app):
        return [h.proto.body for h in app.get("html")
                if ".stMain::before" in h.proto.body]

    def test_the_event_sits_behind_every_page_but_game_detail(self):
        for name in PAGES:
            with self.subTest(page=name):
                st.cache_data.clear()
                app = self.run_page(name, pd.DataFrame([SALE]))
                css = event_css(SALE, sharp=name == "0_Overview")
                self.assertEqual(self.backdrops(app),
                                 [f"<style>{css}</style>"])

    def test_only_overview_names_the_event(self):
        for name in PAGES:
            with self.subTest(page=name):
                st.cache_data.clear()
                app = self.run_page(name, pd.DataFrame([SALE]))
                named = any("Steam Winter Sale is on" in m.value
                            for m in app.markdown)
                self.assertEqual(named, name == "0_Overview")

    def test_a_failing_lookup_falls_back_to_blue(self):
        with self.assertLogs(level="WARNING"):
            app = self.run_page("0_Overview",
                                RuntimeError("no such table"))

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(self.backdrops(app),
                         [f"<style>{STEAM_BLUE_CSS}</style>"])


if __name__ == "__main__":
    unittest.main()
