"""Visual system for the dashboard: palette, chart styling, layout pieces.

The dashboard is black and orange (.streamlit/config.toml), so orange leads
the series. Colors come from a palette validated for colour-vision
deficiency on the dark surface (all-pairs checks for the first three slots,
and the blue/red pair). Colors follow meaning: a job, a series role, or a
direction. They never encode rank, and status colors are reserved for state.
"""

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from html import escape

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

from parsing.front_page import is_steam_image


FONT = 'system-ui, -apple-system, "Segoe UI", sans-serif'


@dataclass(frozen=True)
class Tokens:
    surface: str
    ink: str
    ink_secondary: str
    muted: str
    grid: str
    axis: str
    border: str
    series: tuple
    rise: str
    fall: str


DARK = Tokens(
    surface="#141414",
    ink="#ffffff",
    ink_secondary="#c8c3bc",
    muted="#8c867e",
    grid="#262321",
    axis="#3a3632",
    border="rgba(255,255,255,0.10)",
    series=("#dd7516", "#3987e5", "#199e70"),
    rise="#3987e5",
    fall="#e66767",
)

# A job keeps its color everywhere it appears. The palette is validated for
# three slots, so refresh_hourly (catalog data, ADR 6) shares the catalog's
# color and player_counts_hourly shares players_hourly's; their marker shape
# tells them apart.
JOB_SLOTS = {
    "catalog_daily": 0,
    "refresh_hourly": 0,
    "players_hourly": 1,
    "player_counts_hourly": 1,
    "reviews_daily": 2,
}
JOB_SYMBOLS = {"refresh_hourly": "diamond", "player_counts_hourly": "diamond"}

# How often each job should succeed, for the sidebar's "late" badge.
JOB_EXPECTED_HOURS = {
    "players_hourly": 1,
    "player_counts_hourly": 1,
    "refresh_hourly": 1,
    "catalog_daily": 24,
    "reviews_daily": 24,
}


def tokens():
    # One dark theme; st.context.theme.type does not reliably report a
    # custom theme, so charts do not follow it.
    return DARK


def job_color(job_name):
    """A current job's series color; older job names (daily_legacy) are
    muted so they never share a color with a current job."""
    if job_name not in JOB_SLOTS:
        return tokens().muted

    return tokens().series[JOB_SLOTS[job_name]]


def style(figure, height=340, legend=True, y_title=None, x_title=None):
    """Apply the shared chart style and return the figure."""
    t = tokens()
    figure.update_layout(
        height=height,
        # Transparent, so charts sit on the card or page behind them.
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font={"family": FONT, "size": 13, "color": t.ink_secondary},
        colorway=list(t.series),
        margin={"l": 8, "r": 16, "t": 36 if legend else 12, "b": 8},
        showlegend=legend,
        legend={
            "orientation": "h",
            "x": 0,
            "xanchor": "left",
            "y": 1.02,
            "yanchor": "bottom",
            "title": {"text": ""},
            "font": {"color": t.ink_secondary},
        },
        hoverlabel={
            "bgcolor": t.surface,
            "bordercolor": t.axis,
            "font": {"family": FONT, "color": t.ink},
        },
        bargap=0.35,
        bargroupgap=0.1,
        separators=".,",
    )
    axis = {
        "gridcolor": t.grid,
        "gridwidth": 1,
        "zeroline": False,
        "linecolor": t.axis,
        "tickfont": {"color": t.muted},
        "title": {"font": {"color": t.ink_secondary}},
        "automargin": True,
    }
    figure.update_xaxes(showgrid=False, showline=True, **axis)
    figure.update_yaxes(showgrid=True, showline=False, **axis)

    if y_title is not None:
        figure.update_yaxes(title_text=y_title)

    if x_title is not None:
        figure.update_xaxes(title_text=x_title)

    figure.update_traces(
        marker={"cornerradius": 4, "line": {"width": 0}},
        selector={"type": "bar"},
    )
    figure.update_traces(
        line={"width": 2},
        marker={"size": 8, "line": {"width": 2, "color": t.surface}},
        selector={"type": "scatter"},
    )
    return figure


def show(figure, key=None):
    """Draw a chart. With a key, a click on a bar is reported: the
    selection is returned, and the page decides what the click opens."""
    # Charts are read, not explored. Fixed ranges and no drag mode mean a
    # drag or a stray tap on a phone never zooms into a chart the reader
    # then cannot leave, and a swipe over a chart scrolls the page. Hover
    # labels still work.
    figure.update_layout(dragmode=False)
    figure.update_xaxes(fixedrange=True)
    figure.update_yaxes(fixedrange=True)
    clickable = {}

    if key is not None:
        clickable = {"key": key, "on_select": "rerun",
                     "selection_mode": "points"}
        st.html(f"<style>{CLICKABLE_CHART_CSS}</style>")

    return st.plotly_chart(
        figure,
        theme=None,
        width="stretch",
        config={
            "displayModeBar": False,
            "scrollZoom": False,
            "doubleClick": False,
        },
        **clickable,
    )


# Every date on the dashboard reads "14 Dec 2026"; these are the formats for
# table columns (day_text and format_prague_time write it in texts).
DATE_COLUMN = "D MMM YYYY"
TIME_COLUMN = "D MMM YYYY, HH:mm"
HOVER_DATES = {
    "day": "%a %-d %b %Y",
    "time": "%a %-d %b %Y, %H:%M",
    "month": "%b %Y",
}
DAY_MS = 24 * 3600 * 1000


def date_axis(figure, kind="day"):
    """Date labels short enough to stay level on a phone: "14 Dec".

    kind says what a point is: a "day", a "time" or a "month". The hover
    names it in full. The server doesn't know the screen's width, so the
    number of labels is one that also fits a phone.
    """
    axis = {
        "type": "date",
        "tickangle": 0,
        "nticks": 6,
        "hoverformat": HOVER_DATES[kind],
        "tickformatstops": [
            {"dtickrange": [None, DAY_MS / 2], "value": "%H:%M<br>%-d %b"},
            {"dtickrange": [DAY_MS, "M1"], "value": "%-d %b"},
            {"dtickrange": ["M3", None], "value": "%b<br>%Y"},
        ],
    }

    if kind == "month":
        axis.update(tickformat="%b<br>%Y", tickformatstops=None)

    # With only a few points Plotly puts ticks between them, which would
    # repeat the same day or month.
    dates = pd.to_datetime(pd.Series([
        value for trace in figure.data if trace.x is not None
        for value in trace.x
    ], dtype="object"), utc=True).dropna()
    span = (dates.max() - dates.min()).days if not dates.empty else None

    if kind == "day" and span is not None and span <= 4:
        axis["dtick"] = DAY_MS
    elif kind == "month" and span is not None and span <= 125:
        axis["dtick"] = "M1"

    return figure.update_xaxes(**axis)


def hour_axis(figure):
    """The 24 hours of a day ("00" to "23"), every third one labelled."""
    return figure.update_xaxes(
        type="category", tickangle=0, tickmode="array",
        tickvals=[f"{hour:02d}" for hour in range(0, 24, 3)],
    )


# From this many points on, a dot on each would bury the line on a phone.
MAX_DOTS = 31


def dots(values):
    """Marker settings for a line: a dot per point on a short line. A long
    line only gets one on a lone point between two gaps, which would
    otherwise not show at all."""
    values = pd.Series(values).reset_index(drop=True)

    if len(values) <= MAX_DOTS:
        return {}

    lone = (values.notna() & values.shift().isna()
            & values.shift(-1).isna())
    return {
        "size": [6 if alone else 0 for alone in lone],
        # Plotly makes sized markers see-through by default.
        "opacity": 1,
        "line": {"width": 0},
    }


def line(df, x, series, height=320, y_title=None, y_format=",.0f",
         y_suffix="", dates="day"):
    """A multi-series line chart over time; series maps column -> name.

    Rows with NaN values break the line, so gaps stay visible. dates is the
    kind of date in x (see date_axis). y_suffix is a unit such as "%",
    shown on the axis and on hover; y_title is for units that need words.
    """
    t = tokens()
    figure = go.Figure()

    for index, (column, name) in enumerate(series.items()):
        figure.add_trace(go.Scatter(
            x=df[x],
            y=df[column],
            name=name,
            mode="lines+markers",
            connectgaps=False,
            line={"color": t.series[index % len(t.series)]},
            marker={"color": t.series[index % len(t.series)]},
            hovertemplate=(
                f"%{{y:{y_format}}}{y_suffix}<extra>{name}</extra>"
            ),
        ))

    style(figure, height=height, legend=len(series) > 1, y_title=y_title)

    for trace in figure.data:
        trace.update(marker=dots(trace.y))

    date_axis(figure, dates)
    figure.update_layout(hovermode="x unified")
    figure.update_yaxes(tickformat=y_format, ticksuffix=y_suffix)
    values = pd.concat([df[column] for column in series]).dropna()

    # "120k" leaves a phone more room than "120,000"; the hover is exact.
    if y_format == ",.0f" and not values.empty and values.max() >= 1000:
        figure.update_yaxes(tickformat="~s")

    # A flat series (often the first day after a deploy) would otherwise get
    # sub-unit ticks that all print the same label.
    if values.nunique() <= 1:
        figure.update_yaxes(rangemode="tozero")

    return figure


def as_text(values, fmt):
    """Format each value with a Python format string, "—" when missing.

    For hover labels: Plotly ignores a hovertemplate format with both a
    sign and decimals (x formatted "+.1f" shows -87.17439466856564), so such
    numbers are formatted here and shown as text, e.g.
    as_text(values, "{:+.1f}").
    """
    # MySQL DECIMAL columns arrive as Decimal, which rounds 78.45 down
    # (half to even); as a float it rounds to 78.5 like the tables do.
    return [
        "—" if value is None or pd.isna(value) else fmt.format(float(value))
        for value in values
    ]


# Any longer and a phone has no room left for the bars.
NAME_LENGTH = 20


def short_name(name, limit=NAME_LENGTH):
    """A name cut to `limit` characters with "…"; the hover keeps it whole."""
    name = str(name)
    return name if len(name) <= limit else name[:limit - 1].rstrip() + "…"


def short_axis_names(figure, names):
    """Show long names shortened on the y axis.

    Only the axis text changes: the bars keep their full names, as two
    names can shorten to the same text and would then share one bar.
    """
    names = list(names)
    return figure.update_yaxes(
        tickmode="array",
        tickvals=names,
        ticktext=[short_name(name) for name in names],
    )


def hbar(df, value, label, height=None, x_title=None, value_format=",.0f",
         color=None, hover_lines=()):
    """A horizontal bar chart, largest at the top, one color.

    hover_lines adds a line per (label, column, fmt) under the value, e.g.
    ("average review score:", "avg_review_score", "{:.1f}%").
    """
    t = tokens()
    df = df.sort_values(value)
    customdata = None
    hover_extra = ""

    if hover_lines:
        customdata = pd.DataFrame({
            i: as_text(df[column], fmt)
            for i, (_, column, fmt) in enumerate(hover_lines)
        }).to_numpy()
        hover_extra = "".join(
            f"<br>{name} %{{customdata[{i}]}}"
            for i, (name, _, _) in enumerate(hover_lines)
        )

    figure = go.Figure(go.Bar(
        x=df[value],
        y=df[label],
        orientation="h",
        marker={"color": color or t.series[0]},
        customdata=customdata,
        hovertemplate=(
            f"<b>%{{y}}</b><br>%{{x:{value_format}}}{hover_extra}"
            "<extra></extra>"
        ),
    ))
    style(figure, height=height or max(220, 30 * len(df) + 40),
          legend=False, x_title=x_title)
    figure.update_xaxes(showgrid=True, **count_ticks(df[value].max()))
    figure.update_yaxes(showgrid=False)
    return short_axis_names(figure, df[label])


# Over a clickable chart's plot area the pointer is a hand: every row there
# opens a game (game_bars uses hovermode "y").
CLICKABLE_CHART_CSS = (
    ".stPlotlyChart .nsewdrag { cursor: pointer !important; }"
)

def game_bars(df, value, label, appid, hovertemplate, colors=None,
              customdata_columns=(), x_title=None):
    """Horizontal bars for games that open on a click, largest at the top.

    The names sit in their own column left of the bars, in bright text, and
    are clickable too: each name is the text of an invisible bar. With
    hovermode "y" a click anywhere on a row picks that game. Every trace
    carries the appid as its last customdata value; hovertemplate uses %{y}
    (the full name), %{x} and %{customdata[i]} for customdata_columns.
    colors is one color or a list with one per row, in the order of `df`
    sorted by `value`.
    """
    t = tokens()
    df = df.sort_values(value)
    customdata = df[[*customdata_columns, appid]].to_numpy()
    rows = len(df)
    figure = make_subplots(rows=1, cols=2, shared_yaxes=True,
                           column_widths=[0.48, 0.52],
                           horizontal_spacing=0.02)
    figure.add_trace(go.Bar(
        x=[1] * rows,
        y=df[label],
        orientation="h",
        width=1,
        marker={"color": "rgba(0,0,0,0)"},
        text=[short_name(name) for name in df[label]],
        textposition="inside",
        insidetextanchor="end",
        textfont={"color": t.ink, "size": 13},
        constraintext="none",
        customdata=customdata,
        hoverinfo="none",
    ), row=1, col=1)
    figure.add_trace(go.Bar(
        x=df[value],
        y=df[label],
        orientation="h",
        marker={"color": colors or t.series[0]},
        customdata=customdata,
        hovertemplate=hovertemplate + "<extra></extra>",
    ), row=1, col=2)
    style(figure, height=max(220, 30 * rows + 40), legend=False)
    figure.update_layout(hovermode="y", bargap=0.5,
                         uniformtext={"minsize": 13, "mode": "show"})
    figure.update_yaxes(showticklabels=False, showgrid=False)
    figure.update_xaxes(range=[0, 1], visible=False, row=1, col=1)
    figure.update_xaxes(showgrid=True, title={"text": x_title},
                        tickangle=0, nticks=4, row=1, col=2)
    return figure


def diverging_hbar(df, value, label, hovertemplate, customdata_columns=(),
                   suffix="%", decimals=1):
    """Horizontal bars around zero: blue for a rise, red for a fall.

    The biggest moves either way, largest rise at the top. hovertemplate
    uses %{y}, %{x} and %{customdata[i]} for customdata_columns.
    """
    t = tokens()
    df = df.sort_values(value)
    figure = go.Figure(go.Bar(
        x=df[value],
        y=df[label],
        orientation="h",
        marker={"color": [t.rise if v >= 0 else t.fall for v in df[value]]},
        customdata=df[list(customdata_columns)] if customdata_columns else None,
        hovertemplate=hovertemplate + "<extra></extra>",
    ))
    style(figure, height=max(220, 30 * len(df) + 40), legend=False)
    figure.update_xaxes(showgrid=True, zeroline=True, zerolinecolor=t.axis,
                        ticksuffix=suffix, tickformat=f".{decimals}~f",
                        tickangle=0, nticks=5)
    figure.update_yaxes(showgrid=False)
    return short_axis_names(figure, df[label])


def update_bars(df, hovertemplate, customdata_columns=()):
    """One bar per update, under the name of its game.

    df has `appid`, `name`, `day` (the date as text), `change_pct` and
    `crowded`, in the order to show from the top, a game's rows together.
    Crowded updates are hollow, and a key above the chart then says why.
    """
    t = tokens()
    rows, ticks, game = [], {}, None
    position = 0

    # Rows have numbers, not labels: two updates on one day would otherwise
    # share a bar.
    for update in df.itertuples():
        if update.appid != game:
            position += 0.4 if ticks else 0
            ticks[position] = (
                f'<span style="color:{t.ink}"><b>'
                f"{escape(short_name(update.name))}</b></span>"
            )
            game = update.appid
            position += 1

        ticks[position] = update.day
        rows.append(position)
        position += 1

    changes = df["change_pct"].astype(float)
    colors = [t.rise if change >= 0 else t.fall for change in changes]
    figure = go.Figure(go.Bar(
        x=changes,
        y=rows,
        orientation="h",
        width=0.6,
        text=as_text(changes, "{:+.1f}%"),
        textposition="outside",
        textangle=0,
        textfont={"color": t.ink_secondary},
        cliponaxis=False,
        customdata=df[list(customdata_columns)],
        hovertemplate=hovertemplate + "<extra></extra>",
        showlegend=False,
    ))
    crowded = bool(df["crowded"].any())
    key = (("Only update within 7 days", t.muted),
           ("Another update within 7 days", faded(t.muted)))

    for name, fill in key if crowded else ():
        figure.add_trace(go.Bar(
            x=[None], y=[None], name=name, showlegend=True,
            marker={"color": fill},
        ))

    style(figure, height=int(26 * position + 50 + 30 * crowded),
          legend=crowded)
    figure.update_traces(
        marker={
            "color": [faded(color) if hollow else color
                      for color, hollow in zip(colors, df["crowded"])],
            "line": {"color": colors, "width": 1.5},
        },
        selector=0,
    )

    if crowded:
        figure.update_traces(
            marker_line={"color": t.muted, "width": 1.5}, selector=2
        )

    # Room beside the longest bars for their percentage, also on a phone.
    low, high = min(changes.min(), 0), max(changes.max(), 0)
    room = (high - low or 1) * 0.35
    figure.update_xaxes(showgrid=True, zeroline=True, zerolinecolor=t.axis,
                        ticksuffix="%", tickangle=0, nticks=5,
                        range=[low - room * (low < 0),
                               high + room * (high > 0)])
    figure.update_yaxes(showgrid=False, tickmode="array",
                        tickvals=list(ticks), ticktext=list(ticks.values()),
                        range=[position - 0.4, -0.6])
    return figure.update_layout(
        barmode="overlay",
        legend={"itemclick": False, "itemdoubleclick": False},
    )


def faded(color):
    """A "#rrggbb" color as a faint fill for a hollow bar."""
    red, green, blue = (int(color[i:i + 2], 16) for i in (1, 3, 5))
    return f"rgba({red},{green},{blue},0.2)"


def count_ticks(max_value):
    """Axis settings for counts: SI ticks (500k, 1M) for large values, whole
    numbers for small ones, where SI would print 0.5 as "500m"."""
    if max_value is not None and not pd.isna(max_value) and max_value >= 1000:
        return {"tickformat": "~s", "nticks": 5}

    small = max_value is None or pd.isna(max_value) or max_value <= 5
    return {"tickformat": ",d", "nticks": 5, "dtick": 1 if small else None}


def rank_axis(ranks):
    """Y-axis settings for a rank line: #1 at the top, ticks on whole ranks.

    Plotly's own ticks land on fractions (0.2, 0.4...) that the "d" format
    rounds to repeated labels, and a flat line would stretch down to a rank
    0 that doesn't exist. A fixed range half a rank either side of the data
    and a round step (at most four gaps) avoid both.
    """
    values = pd.Series(ranks).dropna()
    best = int(values.min()) if not values.empty else 1
    worst = int(values.max()) if not values.empty else 1
    span = worst - best
    step = next((step for step in (1, 2, 5, 10, 20, 25, 50)
                 if span <= 4 * step), 100)
    return {
        "range": [worst + 0.5, best - 0.5],
        "autorange": False,
        "tickmode": "linear",
        "tick0": 0,
        "dtick": step,
        "tickformat": "d",
    }


def compact(value):
    """1186957 -> '1.19M'; for tiles where the exact figure is in help."""
    if value is None or pd.isna(value):
        return "N/A"

    value = float(value)

    for limit, suffix in ((1e9, "B"), (1e6, "M"), (1e3, "k")):
        if abs(value) >= limit:
            return f"{value / limit:.3g}{suffix}"

    return f"{value:,.0f}"


ACCENT = "#ff8c1a"


# What sits behind a page: deep blue, the current Steam event's art, or a
# game's Steam art on Game detail. It
# stays still and fades out over the first 1,200 px of scrolling; browsers
# without scroll-driven animations keep it as it is at the top. Charts, tiles,
# cards and alerts get a nearly solid panel, so a backdrop in the color of a chart
# line cannot hide the line.
BACKDROP_CSS = """
.stMain { isolation: isolate; scroll-timeline: --page-scroll block; }
.stMain::before {
  content: ""; position: fixed; inset: 0; z-index: -1;
  pointer-events: none; opacity: __OPACITY__;
  background: __BACKGROUND__;
}
.stApp .stAppHeader { background: transparent; }
.stMain .stMetric,
.stMain .m-tile,
.stMain .stAlert,
.stMain [class*="st-key-card-"],
.stMain .stTabs .stVerticalBlock:has(> .stElementContainer) {
  background: rgba(13,13,13,__PANEL__);
}
/* An alert's own color is see-through: over blue, amber would turn green. */
.stMain .stAlert { border-radius: .35rem; }
@keyframes backdrop-fade { to { opacity: 0; } }
@supports (animation-timeline: scroll()) {
  @media (prefers-reduced-motion: no-preference) {
    .stMain::before {
      animation: backdrop-fade linear both;
      animation-timeline: --page-scroll;
      animation-range: 0 1200px;
    }
  }
}
"""


def backdrop_css(background, opacity, panel=".92"):
    return (BACKDROP_CSS.replace("__BACKGROUND__", background)
            .replace("__OPACITY__", str(opacity))
            .replace("__PANEL__", panel))


# Text outside the panels sits on the backdrop itself.
TEXT_SHADOW_CSS = """
.stMain p { text-shadow: 0 1px 4px #0d0d0d, 0 0 10px #0d0d0d; }
.stMain :is(.stButton, .stAlert) p { text-shadow: none; }
"""

# The backdrop of every page except Game detail while no Steam event runs.
STEAM_BLUE_CSS = backdrop_css(
    """
    radial-gradient(120% 75% at 70% 0, #2a5f8f, #1b3f63 38%, transparent),
    linear-gradient(#17314d, #10202f 45%, #0d0d0d 95%)""",
    opacity=0.85,
) + TEXT_SHADOW_CSS

# Steam's event art is wide, with its lettering in the middle: it sits to the
# right, dark where the page's title is, and ends in black below the header.
EVENT_LAYERS = """
    linear-gradient(90deg, #16202a 12%, rgba(22,32,42,.75) 45%, rgba(22,32,42,.1) 75%),
    linear-gradient(transparent 20%, #0d0d0d 600px),
    url("__ART__") right -40px top / max(88%, 1100px) auto no-repeat,
    linear-gradient(#1f2a35, #0d0d0d 90%)"""
# The description under a page's title is dimmed; over bright art it is not.
EVENT_TEXT_CSS = """
.stMain .page-description { opacity: 1 !important; }
"""
# Only the art's colors, so no lettering sits behind a page's own text. The
# backdrop reaches past the window, or the blur would fade at its edges.
BLUR_CSS = """
.stMain::before { filter: blur(45px) saturate(1.2); inset: -60px; }
"""
# On phones the lettering does not fit, so every page gets blurred art, from
# Steam's smaller picture for phones.
EVENT_PHONE_CSS = """
@media (max-width: 700px) {
  .stMain::before {
    filter: blur(24px); inset: -40px;
    background:
      linear-gradient(rgba(13,13,13,.35), #0d0d0d 600px),
      url("__ART__") center top / auto 420px no-repeat,
      linear-gradient(#1f2a35, #0d0d0d 90%);
  }
}
"""

# Two images are stacked: some newer games have no library art at the plain
# address, and then the browser shows the Store's own page background instead.
# The two gradients darken the bottom and, because text starts there, the left.
GAME_ART_LAYERS = """
    linear-gradient(rgba(13,13,13,.1), #0d0d0d 95%),
    linear-gradient(90deg, rgba(13,13,13,.6), transparent 60%),
    url("https://shared.akamai.steamstatic.com/store_item_assets/steam/apps/__APPID__/library_hero.jpg")
      center top / cover no-repeat,
    url("https://store.akamai.steamstatic.com/images/storepagebackground/app/__APPID__")
      center top / cover no-repeat"""


def game_art_css(appid):
    # int() keeps anything but a game number out of the page's CSS.
    return backdrop_css(
        GAME_ART_LAYERS.replace("__APPID__", str(int(appid))), opacity=0.42
    )


def event_css(event, sharp=False):
    """The backdrop for the current Steam event (dashboard_common.
    current_event), or deep blue for None: its art as it is with sharp
    (Overview), only its colors without."""
    if event is None or not is_steam_image(event["art_url"]):
        return STEAM_BLUE_CSS

    phone_art = event["art_mobile_url"]

    if not is_steam_image(phone_art):
        phone_art = event["art_url"]

    return (
        backdrop_css(EVENT_LAYERS.replace("__ART__", event["art_url"]),
                     opacity=0.7, panel=".97")
        + EVENT_TEXT_CSS
        + TEXT_SHADOW_CSS
        + ("" if sharp else BLUR_CSS)
        + EVENT_PHONE_CSS.replace("__ART__", phone_art)
    )


def plain_markdown(text):
    """Text from a source, escaped so that it cannot act as Markdown."""
    return re.sub(r"([!-/:-@\[-`{-~])", r"\\\1", text)


def event_badge(event):
    name = plain_markdown(event["name"])
    return f":blue-badge[:material/celebration: {name} is on]"


# Where the data and pictures come from, at the bottom of the sidebar.
SOURCE_CREDITS = """
**Data:** [Steam Web API](https://steamcommunity.com/dev) and
[Steam Store](https://store.steampowered.com/) (Valve),
[SteamSpy](https://steamspy.com/).

**Artwork:** from Steam, © Valve and the games' developers and publishers.

Not affiliated with or endorsed by Valve.
"""
EVENT_ART_CREDIT = "Event art: © Valve, via Steam"


def game_art_credit(publisher):
    """Who owns the art behind Game detail; publisher may be missing."""
    owner = "its publisher"

    if isinstance(publisher, str) and publisher.strip():
        owner = plain_markdown(publisher.strip())

    return f"Background art: © {owner}, via Steam"


def page_header(title, description, backdrop=STEAM_BLUE_CSS):
    """A page's title and description, over its backdrop. Game detail passes
    None and adds its own once the game is known."""
    if backdrop is not None:
        st.html(f"<style>{backdrop}</style>")

    st.title(title)
    # A short orange rule under each title, the dashboard's signature.
    st.markdown(
        f"<div style='height:3px;width:56px;background:{ACCENT};"
        "border-radius:2px;margin:-0.9rem 0 0.9rem'></div>",
        unsafe_allow_html=True,
    )
    st.markdown(
        "<p class='page-description' "
        f"style='font-size:1.05rem;margin-top:-0.6rem;opacity:0.75'>"
        f"{description}</p>",
        unsafe_allow_html=True,
    )


def frozen_note(text):
    """A status line for data from a frozen source: icon, label, text."""
    if text:
        st.markdown(
            f":orange-badge[:material/ac_unit: Frozen source] "
            f"<span style='font-size:0.85rem;opacity:0.8'>{text}</span>",
            unsafe_allow_html=True,
        )


def card(title, caption=None):
    """A bordered section; use as `with card(...):`."""
    # The key becomes a CSS class, which BACKDROP_CSS uses to give the card
    # its dark panel. So two cards on one page need different titles.
    container = st.container(border=True, key=f"card-{title}")
    container.markdown(f"**{title}**")

    if caption:
        container.caption(caption)

    return container


def show_exact_values(table, column_config=None, key=None):
    """The numbers behind a chart, in a collapsed "Show exact values" box.

    Goes directly under the chart, never instead of it. Missing values
    (a day without data) show as "—". With a key, a click on a cell is
    reported: the selection is returned, and the page decides what the
    click opens.
    """
    clickable = {}

    if key is not None:
        clickable = {"key": key, "on_select": "rerun",
                     "selection_mode": "single-cell"}

    with st.expander("Show exact values"):
        return st.dataframe(
            table,
            hide_index=True,
            width="stretch",
            column_config=column_config,
            placeholder="—",
            **clickable,
        )


def time_ago(value, now=None):
    if value is None or pd.isna(value):
        return "never"

    now = now or datetime.now(timezone.utc).replace(tzinfo=None)
    seconds = (now - pd.Timestamp(value).to_pydatetime()).total_seconds()

    if seconds < 90:
        return "just now"

    if seconds < 90 * 60:
        return f"{round(seconds / 60)} min ago"

    if seconds < 36 * 3600:
        return f"{round(seconds / 3600)} h ago"

    return f"{round(seconds / 86400)} days ago"


def is_late(job_name, finished_at, now=None):
    """True when a job's last finish is over 1.5 times its expected interval
    ago. Unknown jobs and runs without a finish time are never late."""
    now = now or datetime.now(timezone.utc).replace(tzinfo=None)
    expected = JOB_EXPECTED_HOURS.get(job_name)
    return bool(
        expected is not None
        and finished_at is not None
        and not pd.isna(finished_at)
        and (now - pd.Timestamp(finished_at).to_pydatetime()).total_seconds()
        > expected * 1.5 * 3600
    )


def run_badge(status, warning, finished_at, job_name, now=None):
    """Markdown badge for a job's latest run: icon + label, never color alone.
    """
    late = is_late(job_name, finished_at, now)

    if status == "FAILED":
        return ":red-badge[:material/error: failed]"

    if status == "RUNNING":
        return ":blue-badge[:material/progress_activity: running]"

    if late:
        return ":orange-badge[:material/schedule: late]"

    if warning:
        return ":orange-badge[:material/warning: warnings]"

    return ":green-badge[:material/check_circle: ok]"


STATUS_LABELS = {
    "pass": "✅ pass",
    "warn": "⚠️ warn",
    "fail": "❌ fail",
}


def status_label(status):
    return STATUS_LABELS.get(status, status)
