"""Reading the running Steam event from the Store's front page."""

import unittest
from pathlib import Path

from parsing.front_page import front_page_excerpt, parse_front_page

PAGES = Path(__file__).parent / "fixtures" / "sources" / "front_page"
WINTER_SALE = (PAGES / "winter_sale.html").read_text(encoding="utf-8")
NO_EVENT = (PAGES / "no_event.html").read_text(encoding="utf-8")
SALE_ART = (
    "https://shared.fastly.steamstatic.com/store_item_assets/steam/clusters/"
    "seasonalsales/abee02b9e86b7bfe8b48db81/"
)


class ParseFrontPageTests(unittest.TestCase):
    def test_reads_the_event_and_its_art(self):
        self.assertEqual(parse_front_page(WINTER_SALE), {
            "name": "Steam Winter Sale",
            "art_url": SALE_ART + "f2ea79d720e1b9d11b888e8a14ba11cc8c367236/"
                                  "page_bg_english.webp?t=1797545956",
            "art_mobile_url": SALE_ART
            + "ecc223d0910f80c9dfc6585b6eab272167adba71/"
              "page_bg_mobile_english.webp?t=1797545956",
        })

    def test_a_page_without_an_event_has_none(self):
        self.assertIsNone(parse_front_page(NO_EVENT))

    def test_art_without_an_event_name_is_no_event(self):
        # For example a game's own advertisement across the front page.
        page = WINTER_SALE.replace("The Steam Winter Sale is on now",
                                   "Steam is the ultimate destination")

        self.assertIsNone(parse_front_page(page))

    def test_an_event_name_without_art_is_no_event(self):
        page = WINTER_SALE.replace("page_background_holder", "renamed")

        self.assertIsNone(parse_front_page(page))

    def test_an_event_without_phone_art_still_counts(self):
        page = WINTER_SALE.replace("page_background_holder_mobile", "renamed")
        event = parse_front_page(page)

        self.assertEqual(event["name"], "Steam Winter Sale")
        self.assertIsNone(event["art_mobile_url"])

    def test_art_from_another_server_is_refused(self):
        page = WINTER_SALE.replace("shared.fastly.steamstatic.com",
                                   "steamstatic.com.example.org")

        self.assertIsNone(parse_front_page(page))

    def test_html_entities_in_the_name_are_decoded(self):
        page = WINTER_SALE.replace("Steam Winter Sale is on",
                                   "Steam Hack &amp; Slash Fest is on")

        self.assertEqual(parse_front_page(page)["name"],
                         "Steam Hack & Slash Fest")

    def test_a_name_too_long_for_the_table_is_no_event(self):
        page = WINTER_SALE.replace("Steam Winter Sale is on",
                                   "Steam " + "x" * 200 + " is on")

        self.assertIsNone(parse_front_page(page))

    def test_a_page_that_is_not_the_front_page_is_an_error(self):
        with self.assertRaises(ValueError):
            parse_front_page("<html><body>Sorry, maintenance</body></html>")


class FrontPageExcerptTests(unittest.TestCase):
    def test_keeps_what_the_parser_reads_and_drops_the_rest(self):
        for page in (WINTER_SALE, NO_EVENT):
            excerpt = front_page_excerpt(page)

            self.assertEqual(parse_front_page(excerpt),
                             parse_front_page(page))
            self.assertNotIn("removed from this copy", excerpt)

    def test_an_excerpt_of_an_excerpt_is_the_same(self):
        excerpt = front_page_excerpt(WINTER_SALE)

        self.assertEqual(front_page_excerpt(excerpt), excerpt)

    def test_an_unknown_page_is_cut_short_and_still_an_error(self):
        excerpt = front_page_excerpt("x" * 1_000_000)

        self.assertLess(len(excerpt), 5000)
        with self.assertRaises(ValueError):
            parse_front_page(excerpt)


if __name__ == "__main__":
    unittest.main()
