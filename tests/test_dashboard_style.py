import re
import unittest
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
from streamlit.testing.v1 import AppTest

from dashboard_style import (
    CLICKABLE_CHART_CSS, STEAM_BLUE_CSS, as_text, compact, count_ticks,
    date_axis, diverging_hbar, game_art_css, game_bars, hbar, hour_axis,
    is_late, line, rank_axis, run_badge, time_ago, tokens,
    update_bars,
)


NOW = datetime(2026, 10, 13, 12, 0)


class CompactTests(unittest.TestCase):
    def test_shortens_large_values(self):
        self.assertEqual(compact(1186957), "1.19M")
        self.assertEqual(compact(12345), "12.3k")
        self.assertEqual(compact(2_500_000_000), "2.5B")

    def test_keeps_small_values_and_handles_missing(self):
        self.assertEqual(compact(950), "950")
        self.assertEqual(compact(None), "N/A")
        self.assertEqual(compact(float("nan")), "N/A")


class GameArtCssTests(unittest.TestCase):
    def test_uses_the_games_own_art_with_the_store_background_behind(self):
        css = game_art_css(730)

        # The first image is on top; the second shows when it is missing.
        self.assertLess(css.index("/apps/730/library_hero.jpg"),
                        css.index("/storepagebackground/app/730"))

    def test_only_a_whole_number_reaches_the_css(self):
        with self.assertRaises(ValueError):
            game_art_css('730"); } body { display: none')

    def test_leaves_no_placeholder_behind(self):
        self.assertNotIn("__", game_art_css(730))


class SteamBlueTests(unittest.TestCase):
    def test_loads_nothing_from_outside(self):
        self.assertIn("gradient(", STEAM_BLUE_CSS)
        self.assertNotIn("url(", STEAM_BLUE_CSS)

    def test_leaves_no_placeholder_behind(self):
        self.assertNotIn("__", STEAM_BLUE_CSS)

    def test_fades_and_keeps_panels_like_the_game_art(self):
        for css in (STEAM_BLUE_CSS, game_art_css(730)):
            self.assertIn("animation-range: 0 1200px", css)
            self.assertIn("prefers-reduced-motion", css)

            for panel in (".stMetric", ".m-tile", "st-key-card-", ".stAlert"):
                self.assertIn(panel, css)

    def test_every_card_carries_the_name_the_panel_rule_looks_for(self):
        def page():
            from dashboard_style import card

            with card("Most played right now", "Top 15."):
                pass

        app = AppTest.from_function(page).run()

        self.assertEqual(len(app.exception), 0)
        self.assertIn("st-key-card-", STEAM_BLUE_CSS)
        ids = [block.proto.id for block in app.main.children.values()
               if block.type == "flex_container"]
        self.assertTrue(ids and ids[0].endswith("card-Most played right now"),
                        ids)


class CountTicksTests(unittest.TestCase):
    def test_large_counts_use_si_ticks(self):
        self.assertEqual(count_ticks(1_200_000)["tickformat"], "~s")

    def test_small_counts_stay_whole_numbers(self):
        self.assertEqual(count_ticks(2), {"tickformat": ",d", "nticks": 5,
                                          "dtick": 1})
        self.assertIsNone(count_ticks(400)["dtick"])
        self.assertEqual(count_ticks(None)["dtick"], 1)


class RankAxisTests(unittest.TestCase):
    def test_flat_number_one_never_shows_rank_zero(self):
        axis = rank_axis(pd.Series([1.0, 1.0, 1.0]))
        self.assertEqual(axis["range"], [1.5, 0.5])
        self.assertEqual(axis["dtick"], 1)
        self.assertEqual(axis["tickformat"], "d")

    def test_small_spread_ticks_every_rank(self):
        axis = rank_axis(pd.Series([1.0, 2.0, None]))
        self.assertEqual(axis["range"], [2.5, 0.5])
        self.assertEqual(axis["dtick"], 1)

    def test_wide_spread_uses_round_steps(self):
        self.assertEqual(rank_axis(pd.Series([3, 18]))["dtick"], 5)
        self.assertEqual(rank_axis(pd.Series([1, 100]))["dtick"], 25)

    def test_ticks_stay_on_whole_ranks(self):
        axis = rank_axis(pd.Series([4, 7]))
        self.assertEqual(axis["tickmode"], "linear")
        self.assertEqual(axis["tick0"], 0)
        self.assertEqual(axis["range"], [7.5, 3.5])

    def test_no_ranks_falls_back_to_number_one(self):
        self.assertEqual(rank_axis(pd.Series([None]))["range"], [1.5, 0.5])


class TimeAgoTests(unittest.TestCase):
    def test_buckets(self):
        self.assertEqual(time_ago(None, NOW), "never")
        self.assertEqual(time_ago(datetime(2026, 10, 13, 11, 59), NOW),
                         "just now")
        self.assertEqual(time_ago(datetime(2026, 10, 13, 11, 30), NOW),
                         "30 min ago")
        self.assertEqual(time_ago(datetime(2026, 10, 13, 6, 0), NOW),
                         "6 h ago")
        self.assertEqual(time_ago(datetime(2026, 10, 10, 12, 0), NOW),
                         "3 days ago")


class RunBadgeTests(unittest.TestCase):
    def test_failure_wins_over_everything(self):
        badge = run_badge("FAILED", "warn", datetime(2026, 10, 1),
                          "players_hourly", NOW)
        self.assertIn("red-badge", badge)
        self.assertIn("failed", badge)

    def test_late_when_past_one_and_a_half_intervals(self):
        late = run_badge("SUCCESS", None, datetime(2026, 10, 13, 10, 0),
                         "players_hourly", NOW)
        on_time = run_badge("SUCCESS", None, datetime(2026, 10, 13, 10, 0),
                            "catalog_daily", NOW)
        self.assertIn("late", late)
        self.assertIn("green-badge", on_time)

    def test_warnings_and_unknown_jobs(self):
        warned = run_badge("SUCCESS", "2 rejected",
                           datetime(2026, 10, 13, 11, 50), "players_hourly",
                           NOW)
        unknown = run_badge("SUCCESS", "", datetime(2020, 1, 1), "other", NOW)
        self.assertIn("warnings", warned)
        self.assertIn("ok", unknown)


class IsLateTests(unittest.TestCase):

    def test_is_late(self):
        two_hours_ago = datetime(2026, 10, 13, 10, 0)
        one_hour_ago = datetime(2026, 10, 13, 11, 0)

        self.assertTrue(is_late("players_hourly", two_hours_ago, NOW))
        self.assertFalse(is_late("players_hourly", one_hour_ago, NOW))
        self.assertFalse(is_late("players_hourly", None, NOW))


class GameBarsTests(unittest.TestCase):
    """Overview's clickable game charts: names in their own column."""

    def games(self):
        return pd.DataFrame({
            "appid": [570, 730, 1],
            "name": ["Dota 2", "Counter-Strike 2",
                     "Warhammer 40,000: Dawn of War IV - Deluxe Edition"],
            "players": [600, 1200, 5],
            "rank": [2, 1, 3],
        })

    def figure(self):
        return game_bars(
            self.games(), "players", "name", "appid",
            hovertemplate="<b>%{y}</b><br>%{x:,.0f}",
            customdata_columns=("rank",),
        )

    def test_names_are_their_own_trace_with_bright_text(self):
        names = self.figure().data[0]

        # Smallest first: plotly draws the first row at the bottom, so the
        # largest is on top.
        self.assertEqual(list(names.y), [
            "Warhammer 40,000: Dawn of War IV - Deluxe Edition",
            "Dota 2", "Counter-Strike 2",
        ])
        self.assertEqual(names.textfont.color, tokens().ink)

    def test_long_names_are_shortened(self):
        text = list(self.figure().data[0].text)

        self.assertEqual(text[1:], ["Dota 2", "Counter-Strike 2"])
        self.assertTrue(text[0].endswith("…"))
        self.assertLessEqual(len(text[0]), 20)

    def test_every_trace_carries_the_appid_last(self):
        for trace in self.figure().data:
            self.assertEqual([row[-1] for row in trace.customdata],
                             [1, 570, 730])

    def test_bars_keep_their_hover_columns_first(self):
        bars = self.figure().data[1]

        self.assertEqual([row[0] for row in bars.customdata], [3, 2, 1])
        self.assertEqual(list(bars.x), [5, 600, 1200])

    def test_a_click_anywhere_on_a_row_picks_that_game(self):
        self.assertEqual(self.figure().layout.hovermode, "y")

    def test_axis_tick_names_are_hidden(self):
        layout = self.figure().layout

        self.assertFalse(layout.yaxis.showticklabels)

    def test_bars_are_thinner(self):
        self.assertGreaterEqual(self.figure().layout.bargap, 0.5)

    def test_colors_per_bar(self):
        figure = game_bars(
            self.games(), "players", "name", "appid",
            hovertemplate="%{x}", colors=["#111111", "#222222", "#333333"],
        )

        self.assertEqual(list(figure.data[1].marker.color),
                         ["#111111", "#222222", "#333333"])

    def test_pointer_css_targets_plotly_charts(self):
        self.assertIn("cursor: pointer", CLICKABLE_CHART_CSS)
        self.assertIn("nsewdrag", CLICKABLE_CHART_CSS)


if __name__ == "__main__":
    unittest.main()


SRC = Path(__file__).resolve().parent.parent / "src"


class HoverNumberTests(unittest.TestCase):
    def test_as_text_rounds_and_keeps_the_sign(self):
        self.assertEqual(
            as_text([-87.17439466856564, 12.34, 0], "{:+.1f}"),
            ["-87.2", "+12.3", "+0.0"],
        )

    def test_as_text_handles_decimals_and_missing_values(self):
        self.assertEqual(
            as_text([Decimal("78.45"), None, float("nan")], "{:.1f}%"),
            ["78.5%", "—", "—"],
        )

    def test_hbar_hover_lines_are_rounded_text(self):
        genres = pd.DataFrame({
            "genre": ["Action", "Indie"],
            "game_count": [10, 30],
            "avg_review_score": [Decimal("78.45"), None],
            "top100_games": [3, 1200],
        })
        figure = hbar(genres, "game_count", "genre", hover_lines=(
            ("average review score:", "avg_review_score", "{:.1f}%"),
            ("in the top 100:", "top100_games", "{:,.0f}"),
        ))
        bar = figure.data[0]
        self.assertIn("average review score: %{customdata[0]}",
                      bar.hovertemplate)
        # Sorted smallest first: Action (10), then Indie (30).
        self.assertEqual(bar.customdata.tolist(),
                         [["78.5%", "3"], ["—", "1,200"]])

    def test_no_chart_uses_a_signed_decimal_hover_format(self):
        # Plotly ignores formats like %{x:+.1f} and shows every digit;
        # format such numbers with as_text instead.
        broken = re.compile(r"%\{[^}:]*:[+\- (][^}]*\.\d+~?f\}")
        offenders = [
            f"{path.name}: {match.group()}"
            for path in [SRC / "dashboard_style.py",
                         *sorted((SRC / "dashboard_pages").glob("*.py"))]
            for match in broken.finditer(path.read_text(encoding="utf-8"))
        ]
        self.assertEqual(offenders, [])


class DateAxisTests(unittest.TestCase):
    """One date style, level and short enough for a phone."""

    def axis(self, kind, days=60):
        dates = pd.date_range("2026-11-01", periods=days)
        figure = go.Figure(go.Bar(x=dates, y=list(range(days))))
        return date_axis(figure, kind).layout.xaxis

    def test_labels_are_level_and_few(self):
        for kind in ("day", "time", "month"):
            axis = self.axis(kind)
            self.assertEqual(axis.tickangle, 0)
            self.assertLessEqual(axis.nticks, 6)

    def test_day_labels_have_no_clock_or_year(self):
        formats = [stop.value for stop in self.axis("day").tickformatstops]

        self.assertIn("%-d %b", formats)
        self.assertFalse([f for f in formats if "%m" in f or "%Y-" in f])

    def test_hover_names_the_full_date(self):
        self.assertEqual(self.axis("day").hoverformat, "%a %-d %b %Y")
        self.assertEqual(self.axis("time").hoverformat,
                         "%a %-d %b %Y, %H:%M")
        self.assertEqual(self.axis("month").hoverformat, "%b %Y")

    def test_a_few_days_get_one_label_each(self):
        # Plotly would otherwise repeat a day for its noon tick.
        self.assertEqual(self.axis("day", days=3).dtick, 86_400_000)
        self.assertIsNone(self.axis("day").dtick)

    def test_an_empty_chart_is_fine(self):
        date_axis(go.Figure(), "day")


class LineTests(unittest.TestCase):
    def figure(self, values, **options):
        frame = pd.DataFrame({
            "day": pd.date_range("2026-11-01", periods=len(values)),
            "players": values,
        })
        return line(frame, "day", {"players": "Players"}, **options)

    def test_a_long_line_has_no_dots(self):
        trace = self.figure([1000.0 + i for i in range(60)]).data[0]

        self.assertEqual(set(trace.marker.size), {0})

    def test_a_short_line_keeps_its_dots(self):
        trace = self.figure([1.0, 2.0, 3.0]).data[0]

        self.assertEqual(trace.marker.size, 8)

    def test_a_lone_point_between_gaps_stays_visible(self):
        values = [1000.0 + i for i in range(60)]
        values[20] = values[22] = None
        trace = self.figure(values).data[0]

        self.assertEqual([i for i, size in enumerate(trace.marker.size)
                          if size], [21])
        self.assertEqual(trace.marker.opacity, 1)

    def test_large_counts_are_short_on_the_axis_and_exact_on_hover(self):
        figure = self.figure([120_000.0, 90_000.0])

        self.assertEqual(figure.layout.yaxis.tickformat, "~s")
        self.assertIn("%{y:,.0f}", figure.data[0].hovertemplate)

    def test_a_unit_shows_on_the_axis_and_on_hover(self):
        figure = self.figure([80.0, 81.5], y_format=".1f", y_suffix="%")

        self.assertEqual(figure.layout.yaxis.ticksuffix, "%")
        self.assertIn("%{y:.1f}%<extra>", figure.data[0].hovertemplate)


class ShortBarNameTests(unittest.TestCase):
    NAMES = ["Call of Duty: Modern Warfare II",
             "Call of Duty: Modern Warfare III"]

    def test_names_that_shorten_alike_keep_their_own_bars(self):
        frame = pd.DataFrame({"name": self.NAMES, "value": [1, 2]})

        for figure in (
            diverging_hbar(frame, "value", "name", hovertemplate="%{y}"),
            hbar(frame, "value", "name"),
        ):
            self.assertEqual(list(figure.data[0].y), self.NAMES)
            self.assertEqual(list(figure.layout.yaxis.tickvals), self.NAMES)
            for text in figure.layout.yaxis.ticktext:
                self.assertLessEqual(len(text), 20)
                self.assertTrue(text.endswith("…"))


class UpdateBarsTests(unittest.TestCase):
    def figure(self, crowded=(False, True, False)):
        return update_bars(pd.DataFrame({
            "appid": [1, 1, 2],
            "name": ["Game <One>", "Game <One>", "Two"],
            "day": ["16 Dec 2026", "16 Dec 2026", "7 Dec 2026"],
            "change_pct": [2.47, -2.93, 0.16],
            "crowded": crowded,
        }), hovertemplate="%{customdata[0]}", customdata_columns=("name",))

    def bars(self, figure):
        return figure.data[0]

    def test_each_game_is_named_once_above_its_updates(self):
        axis = self.figure().layout.yaxis
        texts = [re.sub("<[^>]+>", "", text) for text in axis.ticktext]

        self.assertEqual(texts, ["Game &lt;One&gt;", "16 Dec 2026",
                                 "16 Dec 2026", "Two", "7 Dec 2026"])
        # The first row is at the top.
        self.assertGreater(axis.range[0], axis.range[1])

    def test_updates_of_one_day_keep_their_own_bars(self):
        bars = self.bars(self.figure())

        self.assertEqual(len(set(bars.y)), 3)
        self.assertEqual(list(bars.text), ["+2.5%", "-2.9%", "+0.2%"])

    def test_crowded_updates_are_hollow_and_the_key_says_so(self):
        figure = self.figure()
        fills = self.bars(figure).marker.color

        self.assertEqual(fills[0], tokens().rise)
        self.assertNotIn(fills[1], (tokens().rise, tokens().fall))
        self.assertEqual(self.bars(figure).marker.line.color[1],
                         tokens().fall)
        self.assertTrue(figure.layout.showlegend)
        self.assertEqual([t.name for t in figure.data if t.showlegend],
                         ["Only update within 7 days",
                          "Another update within 7 days"])

    def test_no_key_when_no_bar_is_hollow(self):
        self.assertFalse(
            self.figure(crowded=(False,) * 3).layout.showlegend
        )


class HourAxisTests(unittest.TestCase):
    def test_every_third_hour_is_labelled(self):
        axis = hour_axis(go.Figure()).layout.xaxis

        self.assertEqual(axis.type, "category")
        self.assertEqual(list(axis.tickvals)[:3], ["00", "03", "06"])
        self.assertEqual(axis.tickangle, 0)


class OneDateStyleTests(unittest.TestCase):
    def test_no_page_writes_dates_its_own_way(self):
        # Dates come from date_axis, day_text, format_prague_time and the
        # two table formats.
        own_way = re.compile(r"YYYY-MM|%Y-%m|%d %b|%b %-d|%b %d")
        offenders = [
            f"{path.name}: {match.group()}"
            for path in [SRC / "dashboard_common.py",
                         SRC / "dashboard_style.py",
                         *sorted((SRC / "dashboard_pages").glob("*.py"))]
            for match in own_way.finditer(path.read_text(encoding="utf-8"))
        ]
        self.assertEqual(offenders, [])
