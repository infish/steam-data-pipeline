"""Motion for the dashboard: one small kit used on every page.

The pieces (README, "Dashboard"): job colours with a soft glow, a
liquid fill, a breathing glow while something runs, a spring entrance, a
completion moment (flare, round ripple, check mark), an even exit, honest
progress that never claims to be done early, and numbers that count up.

Motion always means something: breathing only while a job runs, a ripple
only when one finishes, a spring only for something new. Every animation
stops for visitors whose system asks for reduced motion.

The CSS is injected once per page (inject_motion_css). The job bubbles and
the count-up need JavaScript; they run in one inline component
(job_bubbles), which keeps its state in the browser between the 5-second
checks and across pages, so the liquid rises smoothly instead of jumping.
"""

import math
import statistics
from datetime import datetime, timezone
from urllib.parse import quote

import pandas as pd
import streamlit as st

from dashboard_common import DashboardBusy, read_sql
from dashboard_style import DARK, job_color
from jobs.registry import JOBS


# Each job's colour (dashboard_style's palette) and the letter in its bubble.
JOB_LETTERS = {
    "catalog_daily": "C",
    "players_hourly": "P",
    "player_counts_hourly": "N",
    "refresh_hourly": "R",
    "reviews_daily": "V",
}
# What the hover card says about each job.
JOB_INFO = {
    "catalog_daily": (
        "Daily catalog",
        "SteamSpy reference pages (weekly) and Store prices for every game.",
    ),
    "players_hourly": (
        "Hourly player charts",
        "Valve's top-100 and most-played charts, plus the tracked games.",
    ),
    "player_counts_hourly": (
        "Player counts per game",
        "Recently charted games every hour, every other game once a day.",
    ),
    "refresh_hourly": (
        "Hourly refresh",
        "Store details, tags and review summaries for a slice of the "
        "catalog.",
    ),
    "reviews_daily": (
        "Daily reviews",
        "Review summaries, histograms and news for the tracked games.",
    ),
}

# A run still marked RUNNING after its job's time limit plus this margin
# (marts and checks run after the limit) is not running: the process ended
# without finishing it, for example when the app was restarted for an
# update. Its row stays RUNNING until the job's next run reaps it.
INTERRUPTED_MARGIN_MINUTES = 10
DEFAULT_LIMIT_MINUTES = 10  # jobs without a time limit (players_hourly)
GLOW_ALPHA = (0.45, 0.18)  # inner and outer glow, tuned for the dark page
FAILED_COLOR = DARK.fall

CHECK_SECONDS = 3
DEFAULT_EXPECTED_SECONDS = 60


def hex_to_rgba(color, alpha):
    color = color.lstrip("#")
    red, green, blue = (int(color[i:i + 2], 16) for i in (0, 2, 4))
    return f"rgba({red},{green},{blue},{alpha})"


def job_style(job_name):
    """CSS custom properties for a job: its colour and two glow shades."""
    color = job_color(job_name)
    inner, outer = GLOW_ALPHA
    return (
        f"--c:{color};--g:{hex_to_rgba(color, inner)};"
        f"--g2:{hex_to_rgba(color, outer)}"
    )


MOTION_CSS = """
:root {
  --m-spring: cubic-bezier(.34, 1.56, .64, 1);
  --m-ease: cubic-bezier(.65, 0, .35, 1);
  --m-border: #2e2a26;
}
@keyframes m-spring {
  0% { transform: scale(0); }
  55% { transform: scale(1.12); }
  75% { transform: scale(.95); }
  100% { transform: scale(1); }
}
@keyframes m-breathe {
  0%, 100% { filter: drop-shadow(0 0 3px var(--g)) drop-shadow(0 0 8px var(--g2)); }
  50% { filter: drop-shadow(0 0 6px var(--g)) drop-shadow(0 0 15px var(--g2)); }
}
@keyframes m-flare {
  35% { filter: drop-shadow(0 0 9px var(--g)) drop-shadow(0 0 24px var(--g)); }
  100% { filter: drop-shadow(0 0 3px var(--g)) drop-shadow(0 0 8px var(--g2)); }
}
@keyframes m-vanish {
  30% { transform: scale(1.08); opacity: 1; }
  100% { transform: scale(0); opacity: 0; }
}
@keyframes m-ripple {
  from { transform: scale(1); opacity: .9; stroke-width: 2.5; }
  to { transform: scale(1.9); opacity: 0; stroke-width: .5; }
}
@keyframes m-drift { to { transform: translateX(-40px); } }

.m-wave { animation: m-drift 2.2s linear infinite; }
.m-wave2 { animation: m-drift 3.4s linear infinite reverse; }
.m-glow { filter: drop-shadow(0 0 3px var(--g)) drop-shadow(0 0 8px var(--g2)); }
.m-live { animation: m-breathe 2.4s ease-in-out infinite; }

.m-dot {
  display: inline-block; width: .55rem; height: .55rem; border-radius: 50%;
  background: var(--c); margin-right: .45rem; vertical-align: .05rem;
}

/* The job dock: a bubble per running job at the top right of every page,
   fixed under Streamlit's top bar, above the page. */
#m-bubbles {
  position: fixed; top: 4.1rem; right: 1.1rem; z-index: 1000;
  display: flex; align-items: center; pointer-events: none;
}
#m-bubbles.m-inpage { position: absolute; top: 4.1rem; right: .6rem; }
#m-bubbles .m-slot {
  width: 54px; height: 50px; display: flex; justify-content: center;
  align-items: center; transition: width .5s var(--m-ease);
}
#m-bubbles .m-slot.m-gone { width: 0; }
#m-bubbles .m-bub.m-out {
  animation: m-vanish .5s cubic-bezier(.55, 0, .75, 0) forwards;
}

/* The hover card of a bubble. */
#m-tip {
  position: fixed; z-index: 1001; width: 250px; box-sizing: border-box;
  padding: 11px 13px 10px; border-radius: 8px; pointer-events: none;
  background: #1a1a1a; border: 1px solid #2e2a26; color: #ededed;
  font-size: 13px; line-height: 1.45;
  box-shadow: 0 10px 30px rgba(0, 0, 0, .45), 0 0 18px var(--g2);
  opacity: 0; transform: translateY(-4px);
  transition: opacity .15s ease-out, transform .15s ease-out;
}
#m-tip.m-show { opacity: 1; transform: none; }
#m-tip .m-tip-head { display: flex; align-items: center; gap: 7px; }
#m-tip .m-tip-dot {
  width: 9px; height: 9px; border-radius: 50%; flex: none;
  box-shadow: 0 0 6px var(--g);
}
#m-tip .m-tip-title { font-weight: 600; }
#m-tip .m-tip-code {
  margin-left: auto; font-family: "Source Code Pro", monospace;
  font-size: 11px; color: #8c867e;
}
#m-tip .m-tip-about { color: #c8c3bc; font-size: 12px; margin: 5px 0 9px; }
#m-tip .m-tip-bar {
  height: 4px; border-radius: 2px; background: #2e2a26; overflow: hidden;
}
#m-tip .m-tip-bar span {
  display: block; height: 100%; width: 0; background: var(--c);
  border-radius: 2px; box-shadow: 0 0 6px var(--g);
}
#m-tip .m-tip-row {
  display: flex; justify-content: space-between; gap: 8px; margin-top: 7px;
}
#m-tip .m-tip-state { font-weight: 600; }
#m-tip .m-tip-state.m-tip-failed { color: __FAILED__; }
#m-tip .m-tip-time, #m-tip .m-tip-meta { color: #8c867e; font-size: 12px; }
#m-tip .m-tip-meta { margin-top: 2px; }
#m-bubbles .m-bub {
  width: 42px; height: 42px; pointer-events: auto; cursor: default;
  transform-origin: 50% 50%; animation: m-spring .7s var(--m-spring) both;
}
#m-bubbles .m-bub svg { overflow: visible; display: block; }
#m-bubbles .m-bub.m-done .m-glow { animation: m-flare .9s ease-out forwards; }
#m-bubbles .m-ripple {
  transform-box: fill-box; transform-origin: center;
  animation: m-ripple 1s ease-out forwards;
}

/* Liquid gauge tiles, matching st.metric(border=True). */
.m-tile {
  position: relative; border: 1px solid var(--m-border); border-radius: 5.6px;
  padding: 15px; min-height: 108px; box-sizing: border-box;
}
.m-tile .m-label { font-size: 14px; line-height: 1.6; color: #ededed;
  padding-right: 40px; }
.m-tile .m-value { font-size: 36px; line-height: 52px; margin-top: 2px;
  color: #ededed; white-space: nowrap; }
.m-tile .m-note { font-size: 12px; color: #8c867e; }
.m-tile .m-gauge { position: absolute; top: 12px; right: 12px; }
.m-gauge { display: block; }
.m-gauges { display: flex; flex-wrap: wrap; gap: 1.1rem 1.4rem; margin: .25rem 0 1rem; }
.m-gauges .m-item { display: flex; align-items: center; gap: .6rem; min-width: 11.5rem; }
.m-gauges .m-name { font-size: 13px; color: #ededed; }
.m-gauges .m-age { font-size: 12px; color: #8c867e; }

/* Icons without their font (see iconFallback in the script): the icon's
   name is hidden and a plain symbol, or nothing, takes its place. */
html.m-no-icons [data-m-icon] {
  font-size: 0 !important; overflow: hidden; justify-content: center;
}
html.m-no-icons [data-m-icon]::after {
  content: attr(data-m-icon); font: 600 15px/1 system-ui, sans-serif;
}

@media (prefers-reduced-motion: reduce) {
  .m-wave, .m-wave2, .m-live,
  #m-bubbles .m-bub, #m-bubbles .m-bub.m-out, #m-bubbles .m-ripple,
  #m-bubbles .m-bub.m-done .m-glow { animation: none; }
  #m-bubbles .m-slot, #m-tip { transition: none; }
}
"""


def inject_motion_css():
    css = MOTION_CSS.replace("__FAILED__", FAILED_COLOR)
    st.html(f"<style>{css}</style>")


def dot(job_name, live=False):
    """A small dot in the job's colour; it breathes while the job runs."""
    live_class = " m-live" if live else ""
    return (
        f"<span class='m-dot{live_class}' style='{job_style(job_name)}'"
        " aria-hidden='true'></span>"
    )


def wave_path(amplitude):
    """A sine wave twice as wide as a gauge (it drifts by one period)."""
    points = " ".join(
        f"L{x} {6 + amplitude * math.sin(x / 40 * 2 * math.pi):.2f}"
        for x in range(0, 125, 5)
    )
    return f"M0 6 {points} L120 60 L0 60 Z"


GAUGE_SVG_CSS = (
    "@keyframes d{to{transform:translateX(-40px)}}"
    "@keyframes r{from{transform:translateY(46px)}}"
    ".w{animation:d 2.2s linear infinite}"
    ".w2{animation:d 3.4s linear infinite reverse}"
    ".l{animation:r 1.4s cubic-bezier(.65,0,.35,1) both}"
    "@media (prefers-reduced-motion:reduce){.w,.w2,.l{animation:none}}"
)


def liquid_gauge(fraction, color, size=44, label=None):
    """A circle filled with gently moving liquid up to `fraction`, as an
    <img> holding a self-contained SVG: st.html's sanitiser removes inline
    <svg>, but keeps images, and CSS inside an SVG image still animates.
    The level rises from empty on load. `label` (optional) sits in the
    middle, in the colour above the liquid and white where it is covered.
    """
    fraction = 0.0 if pd.isna(fraction) else max(0.0, min(1.0, fraction))
    level = 40 - fraction * 44
    text = ""

    if label:
        text = (
            f"<text x='22' y='26.5' text-anchor='middle' font-size='12'"
            f" font-family='sans-serif' font-weight='600' fill='{color}'>"
            f"{label}</text><text x='22' y='26.5' text-anchor='middle'"
            f" font-size='12' font-family='sans-serif' font-weight='600'"
            f" fill='#fff' clip-path='url(#t)'>{label}</text>"
        )

    svg = (
        f"<svg xmlns='http://www.w3.org/2000/svg' width='{size}'"
        f" height='{size}' viewBox='-4 -4 52 52'><style>{GAUGE_SVG_CSS}"
        f"</style><defs><clipPath id='c'><circle cx='22' cy='22' r='18.5'/>"
        f"</clipPath><clipPath id='t'><rect x='0' y='{level + 6:.2f}'"
        f" width='44' height='44'/></clipPath></defs>"
        f"<circle cx='22' cy='22' r='18.5' fill='#141414' stroke='{color}'"
        f" stroke-opacity='.3' stroke-width='2'/>"
        f"<g clip-path='url(#c)'><g transform='translate(0,{level:.2f})'>"
        f"<g class='l'><path class='w2' d='{wave_path(2.2)}' fill='{color}'"
        f" fill-opacity='.45'/><path class='w' d='{wave_path(1.6)}'"
        f" fill='{color}'/></g></g></g>"
        f"<circle cx='22' cy='22' r='18.5' fill='none' stroke='{color}'"
        f" stroke-width='2'/>{text}</svg>"
    )
    glow = (
        f"--g:{hex_to_rgba(color, GLOW_ALPHA[0])};"
        f"--g2:{hex_to_rgba(color, GLOW_ALPHA[1])}"
    )
    return (
        f"<img class='m-gauge m-glow' style='{glow}' width='{size}'"
        f" height='{size}' alt='{round(fraction * 100)}%'"
        f" src='data:image/svg+xml,{quote(svg)}'>"
    )


def gauge_tile(label, value_text, fraction, color, note=None, help_text=None):
    """A bordered tile like st.metric(border=True), with a liquid gauge."""
    title = f" title='{help_text}'" if help_text else ""
    note_html = f"<div class='m-note'>{note}</div>" if note else ""
    return (
        f"<div class='m-tile'{title}><div><div class='m-label'>{label}</div>"
        f"<div class='m-value' data-testid='stMetricValue'>{value_text}</div>"
        f"{note_html}</div>"
        f"{liquid_gauge(fraction, color, size=34)}</div>"
    )


# ---- Job bubbles ------------------------------------------------------------

def expected_seconds(history):
    """Median duration of each job's last successful runs, in seconds."""
    expected = {}

    for job_name, group in history.groupby("job_name"):
        durations = [
            value for value in group["duration_seconds"]
            if value is not None and not pd.isna(value) and value > 0
        ]

        if durations:
            expected[job_name] = float(statistics.median(durations))

    return expected


def is_interrupted(job_name, status, started_at, now):
    """Whether a run marked RUNNING has outlived any possible run."""
    if status != "RUNNING" or started_at is None or pd.isna(started_at):
        return False

    job = JOBS.get(job_name)
    limit = (
        job.time_limit_minutes
        if job is not None and job.time_limit_minutes is not None
        else DEFAULT_LIMIT_MINUTES
    )
    return (now - started_at).total_seconds() > (
        limit + INTERRUPTED_MARGIN_MINUTES
    ) * 60


def job_states(latest, expected, now):
    """What the dock draws: one entry per current job, in a fixed order,
    from each job's latest run. `now` is naive UTC, like the stored times.
    """
    by_job = {run.job_name: run for run in latest.itertuples()}
    entries = []

    for job_name, letter in JOB_LETTERS.items():
        title, about = JOB_INFO.get(job_name, (job_name, ""))
        entry = {
            "job": job_name,
            "title": title,
            "about": about,
            "letter": letter,
            "style": job_style(job_name),
            "expected": expected.get(job_name, DEFAULT_EXPECTED_SECONDS),
            "id": None,
            "status": None,
            "elapsed": 0.0,
            "since": None,
        }
        run = by_job.get(job_name)

        if run is not None:
            finished = None if pd.isna(run.finished_at) else run.finished_at
            entry.update(
                id=int(run.run_id),
                status=(
                    "INTERRUPTED"
                    if is_interrupted(job_name, run.status, run.started_at,
                                      now)
                    else run.status
                ),
                elapsed=max(
                    0.0, ((finished or now) - run.started_at).total_seconds()
                ),
                since=(
                    None if finished is None
                    else max(0.0, (now - finished).total_seconds())
                ),
            )

        entries.append(entry)

    return entries


@st.cache_data(ttl=CHECK_SECONDS, show_spinner=False)
def latest_runs_now():
    """Each job's latest run, at most CHECK_SECONDS old.

    Shared by every visitor, so at most one small query per check however
    many people watch. The dock and the sidebar's run badges both read it,
    so a badge never lags behind the bubble beside it.
    """
    jobs = list(JOB_LETTERS)
    return read_sql(
        f"""
        SELECT runs.run_id, runs.job_name, runs.status, runs.started_at,
               runs.finished_at, runs.warning_message
        FROM pipeline_runs AS runs
        JOIN (
            SELECT MAX(run_id) AS run_id
            FROM pipeline_runs
            WHERE job_name IN ({", ".join(["%s"] * len(jobs))})
            GROUP BY job_name
        ) AS latest ON latest.run_id = runs.run_id
        """,
        tuple(jobs)
    )


def running_jobs(now=None):
    """Jobs with a run in progress now (the dock's shared 3-second query),
    for the sidebar's breathing dots; an interrupted run is not one."""
    now = now or datetime.now(timezone.utc).replace(tzinfo=None)
    return {
        run.job_name for run in latest_runs_now().itertuples()
        if run.status == "RUNNING"
        and not is_interrupted(run.job_name, run.status, run.started_at, now)
    }


@st.cache_data(ttl=300, show_spinner=False)
def _run_history():
    return read_sql(
        """
        SELECT job_name,
               TIMESTAMPDIFF(MICROSECOND, started_at, finished_at) / 1e6
                   AS duration_seconds
        FROM (
            SELECT job_name, started_at, finished_at,
                   ROW_NUMBER() OVER (
                       PARTITION BY job_name ORDER BY run_id DESC
                   ) AS position
            FROM pipeline_runs
            WHERE status = 'SUCCESS'
              AND started_at >= UTC_TIMESTAMP() - INTERVAL 7 DAY
        ) AS recent
        WHERE position <= 10
        """
    )


BUBBLES_JS = r"""
const R = 18.5;
const DONE_HOLD_MS = 1500;
const SHORT_RUN_SECONDS = 20;
const reduced = () =>
  window.matchMedia("(prefers-reduced-motion: reduce)").matches;

function wavePath(amp) {
  let d = "M0 6";
  for (let x = 0; x <= 120; x += 5)
    d += " L" + x + " " + (6 + amp * Math.sin(x / 40 * 2 * Math.PI)).toFixed(2);
  return d + " L120 60 L0 60 Z";
}

function duration(seconds) {
  seconds = Math.max(0, Math.round(seconds));
  if (seconds < 60) return seconds + " s";
  if (seconds < 3600) {
    const s = seconds % 60;
    return Math.floor(seconds / 60) + " min" + (s ? " " + s + " s" : "");
  }
  return Math.floor(seconds / 3600) + " h " + Math.round(seconds % 3600 / 60) + " min";
}

function setText(el, text) { if (el.textContent !== text) el.textContent = text; }

// The dock: a bubble for each running job, at the top right of every page.
// It springs in, fills with liquid toward the expected end, and when the
// run ends fills, ripples, shows a check or a cross and pops away. A run
// shorter than the check between two checks still shows its finish.
function createMotion() {
  const layer = document.createElement("div");
  layer.id = "m-bubbles";
  // On a phone the dock belongs to the top of the page and scrolls away
  // with it, instead of covering the content under a thumb. The page
  // scrolls inside Streamlit's main block, so the layer moves in there.
  const phone = window.matchMedia("(max-width: 640px)");
  function place() {
    const main = phone.matches && document.querySelector('[data-testid="stMain"]');
    const home = main || document.body;
    if (layer.parentNode !== home) home.appendChild(layer);
    layer.classList.toggle("m-inpage", !!main);
  }
  place();
  phone.addEventListener("change", place);
  const bubbles = new Map();   // job -> bubble
  const lastRun = new Map();   // job -> latest run id seen
  let first = true;

  // One hover card, shared by the bubbles; only its text changes while it
  // is shown, so it never flickers.
  const card = document.createElement("div");
  card.id = "m-tip";
  card.setAttribute("role", "tooltip");
  card.innerHTML =
    '<div class="m-tip-head"><span class="m-tip-dot"></span>' +
    '<span class="m-tip-title"></span><span class="m-tip-code"></span></div>' +
    '<div class="m-tip-about"></div>' +
    '<div class="m-tip-bar"><span></span></div>' +
    '<div class="m-tip-row"><span class="m-tip-state"></span>' +
    '<span class="m-tip-time"></span></div>' +
    '<div class="m-tip-meta"></div>';
  document.body.appendChild(card);
  const tip = {
    dot: card.querySelector(".m-tip-dot"), title: card.querySelector(".m-tip-title"),
    code: card.querySelector(".m-tip-code"), about: card.querySelector(".m-tip-about"),
    bar: card.querySelector(".m-tip-bar span"), state: card.querySelector(".m-tip-state"),
    time: card.querySelector(".m-tip-time"), meta: card.querySelector(".m-tip-meta"),
  };
  let hovered = null;

  function showCard(b) {
    hovered = b;
    const s = b.state;
    tip.dot.style.background = "var(--c)";
    card.setAttribute("style", s.style);
    setText(tip.title, s.title);
    setText(tip.code, s.job);
    setText(tip.about, s.about);
    const box = b.bub.getBoundingClientRect();
    card.style.top = (box.bottom + 10) + "px";
    card.style.right = Math.max(8, window.innerWidth - box.right - 6) + "px";
    fillCard(b);
    card.classList.add("m-show");
  }
  function hideCard(b) { if (hovered === b) { hovered = null; card.classList.remove("m-show"); } }
  // The card is placed once, under its bubble; scrolling would leave it
  // floating over the wrong spot.
  document.addEventListener("scroll", () => hideCard(hovered), true);

  function fillCard(b) {
    const s = b.state;
    const sec = b.endSec !== null ? b.endSec : (performance.now() - b.t0) / 1000;
    let state, time;
    if (b.mode === "running" && sec > s.expected) {
      // Past the usual time a percentage would be a guess.
      state = "Running, longer than usual";
      time = duration(sec) + " · usually ~" + duration(s.expected);
    } else if (b.mode === "running") {
      state = "Running · " + Math.round(sec / s.expected * 100) + "%";
      time = duration(sec) + " of ~" + duration(s.expected);
    } else {
      state = b.failed ? "Failed" : "Finished";
      time = "in " + duration(sec);
    }
    setText(tip.state, state);
    setText(tip.time, time);
    tip.bar.style.width = Math.round(b.shown * 100) + "%";
    tip.state.className = "m-tip-state" + (b.failed ? " m-tip-failed" : "");
    setText(tip.meta, "Started " + b.startedAt);
  }

  function clock(ms) {
    return new Date(ms).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  }

  function make(s) {
    const id = "mb-" + s.job;
    const slot = document.createElement("div");
    slot.className = "m-slot";
    slot.innerHTML =
      '<div class="m-bub" style="' + s.style + '" aria-label="' + s.title + ' running">' +
      '<svg width="42" height="42" viewBox="0 0 44 44">' +
      '<defs><clipPath id="' + id + 'c"><circle cx="22" cy="22" r="' + R + '"/></clipPath>' +
      '<clipPath id="' + id + 't"><rect class="m-tclip" x="0" y="50" width="44" height="44"/></clipPath></defs>' +
      '<g class="m-glow m-live">' +
      '<circle cx="22" cy="22" r="' + R + '" fill="#141414" stroke="var(--c)" stroke-opacity=".3" stroke-width="2"/>' +
      '<g clip-path="url(#' + id + 'c)"><g class="m-lv" transform="translate(0,44)">' +
      '<path class="m-wave2" d="' + wavePath(2.2) + '" fill="var(--c)" fill-opacity=".45"/>' +
      '<path class="m-wave" d="' + wavePath(1.6) + '" fill="var(--c)"/></g></g>' +
      '<circle cx="22" cy="22" r="' + R + '" fill="none" stroke="var(--c)" stroke-width="2"/></g>' +
      '<text class="m-l1" x="22" y="27" text-anchor="middle" font-size="14" font-weight="600" fill="var(--c)">' + s.letter + '</text>' +
      '<text class="m-l2" x="22" y="27" text-anchor="middle" font-size="14" font-weight="600" fill="#fff" clip-path="url(#' + id + 't)">' + s.letter + '</text>' +
      '</svg></div>';
    layer.appendChild(slot);
    const b = {
      slot, bub: slot.firstChild, state: s, mode: "running", runId: s.id,
      lv: slot.querySelector(".m-lv"), clip: slot.querySelector(".m-tclip"),
      glow: slot.querySelector(".m-glow"),
      l1: slot.querySelector(".m-l1"), l2: slot.querySelector(".m-l2"),
      t0: performance.now() - s.elapsed * 1000, endSec: null,
      startedAt: clock(Date.now() - s.elapsed * 1000),
      shown: 0, marked: false, holdUntil: 0, failed: false,
      updatedAt: performance.now(),
    };
    b.bub.addEventListener("mouseenter", () => showCard(b));
    b.bub.addEventListener("mouseleave", () => hideCard(b));
    return b;
  }

  function finish(b, s) {
    b.mode = "finishing";
    b.failed = s.status === "FAILED";
    b.endSec = s.elapsed;
    b.state = s;
  }

  function mark(b) {
    b.marked = true;
    b.holdUntil = performance.now() + DONE_HOLD_MS;
    b.l1.textContent = "";
    b.l2.textContent = b.failed ? "✕" : "✓";
    b.glow.classList.remove("m-live");
    b.bub.classList.add("m-done");
    const ring = document.createElementNS("http://www.w3.org/2000/svg", "circle");
    ring.setAttribute("class", "m-ripple");
    ring.setAttribute("cx", "22"); ring.setAttribute("cy", "22");
    ring.setAttribute("r", String(R)); ring.setAttribute("fill", "none");
    ring.setAttribute("stroke", b.failed ? "__FAILED__" : "var(--c)");
    b.bub.querySelector("svg").appendChild(ring);
  }

  function leave(b) {
    b.mode = "leaving";
    hideCard(b);
    b.bub.classList.add("m-out");
    setTimeout(() => {
      b.slot.classList.add("m-gone");
      setTimeout(() => {
        b.slot.remove();
        if (bubbles.get(b.state.job) === b) bubbles.delete(b.state.job);
      }, 520);
    }, 480);
  }

  // The level eases toward its target at the same speed at any tick rate
  // (a time constant, not a fraction per frame). Animation frames pause in
  // a hidden tab; a slower timer then keeps the states moving.
  const EASE_MS = 270;
  let lastTick = performance.now();
  function tick() {
    const now = performance.now();
    const ease = 1 - Math.exp(-(now - lastTick) / EASE_MS);
    lastTick = now;
    for (const b of bubbles.values()) {
      if (b.mode === "leaving") continue;
      const target = b.mode === "running"
        ? Math.min((now - b.t0) / 1000 / b.state.expected, 0.93) : 1;
      b.shown = reduced() ? target : b.shown + (target - b.shown) * ease;
      const y = 40 - b.shown * 44;
      b.lv.setAttribute("transform", "translate(0," + y.toFixed(2) + ")");
      b.clip.setAttribute("y", (y + 6).toFixed(2));
      if (b.mode === "finishing" && !b.marked && b.shown > 0.985) mark(b);
      if (b.mode === "finishing" && b.marked && now > b.holdUntil) leave(b);
      if (hovered === b) fillCard(b);
    }
  }
  function frame() { tick(); requestAnimationFrame(frame); }
  requestAnimationFrame(frame);
  setInterval(() => { if (performance.now() - lastTick > 400) tick(); }, 250);

  function update(states) {
    place();   // Streamlit may have rebuilt the main block
    for (const s of states) {
      const b = bubbles.get(s.job);
      const isNew = s.id !== null && s.id !== lastRun.get(s.job);
      if (s.status === "RUNNING") {
        if (!b || b.mode === "leaving") bubbles.set(s.job, make(s));
        else if (b.runId !== s.id) { b.runId = s.id; b.t0 = performance.now() - s.elapsed * 1000; }
        else b.state = s;
      } else if (b && b.mode === "running") {
        finish(b, s);
      } else if (!first && isNew && (s.status === "SUCCESS" || s.status === "FAILED")
                 && s.since !== null && s.since < SHORT_RUN_SECONDS) {
        // Started and ended between two checks (players takes ~1 s).
        const quick = make(s);
        bubbles.set(s.job, quick);
        finish(quick, s);
      }
      if (s.id !== null) lastRun.set(s.job, s.id);
    }
    first = false;
  }

  // Count-up: the dashboard's number tiles roll up to a new value.
  const values = new WeakMap();
  // The text node holding the number; React may split the value into
  // several text nodes (" ", "6.07M", " "). It is changed in place, never
  // replaced, because React keeps a reference to it for later updates.
  function numberNode(el) {
    const walker = document.createTreeWalker(el, NodeFilter.SHOW_TEXT);
    for (let node = walker.nextNode(); node; node = walker.nextNode())
      if (/[0-9]/.test(node.nodeValue)) return node;
    return null;
  }
  const COUNT_MS = 1900;
  function animateNumber(el) {
    const node = numberNode(el);
    if (!node) return;
    const text = node.nodeValue;
    const state = values.get(el) || {};
    if (state.text === text || state.writing === text) return;
    const match = text.match(/^([^0-9-]*)(-?[0-9][0-9,]*(?:\.[0-9]+)?)(.*)$/s);
    if (!match || reduced()) { values.set(el, { text }); return; }
    const to = parseFloat(match[2].replace(/,/g, ""));
    const decimals = (match[2].split(".")[1] || "").length;
    const grouped = match[2].includes(",");
    const from = state.value === undefined ? 0 : state.value;
    const format = v => match[1] + v.toLocaleString("en-US", {
      minimumFractionDigits: decimals, maximumFractionDigits: decimals,
      useGrouping: grouped }) + match[3];
    const mine = { text, value: to, writing: null };
    values.set(el, mine);
    // Stops when React shows a newer value (that starts its own count-up).
    const write = out => {
      if (values.get(el) !== mine) return false;
      if (node.nodeValue !== text && node.nodeValue !== mine.writing)
        return false;
      mine.writing = out;
      node.nodeValue = out;
      return true;
    };
    // A strong ease-out (quintic): the number races most of the way, then
    // slows right down, so the last digits tick by before it settles.
    const t0 = performance.now();
    (function step() {
      const t = Math.min(1, (performance.now() - t0) / COUNT_MS);
      const out = t < 1
        ? format(from + (to - from) * (1 - Math.pow(1 - t, 5))) : text;
      if (write(out) && t < 1) requestAnimationFrame(step);
    })();
    // Animation frames pause in a hidden tab: never leave a half-counted
    // number on screen.
    setTimeout(() => write(text), COUNT_MS + 100);
  }
  // Charts: when a chart first appears, each bar grows from its base (left
  // to right, bottom to top, or outward from zero for a negative value),
  // each line draws from left to right, and points pop in. Plotly updates
  // a drawn chart in place, so this plays once per chart.
  const drawn = new WeakSet();
  const GROW = { duration: 900, easing: "cubic-bezier(.22, 1, .36, 1)",
                 fill: "backwards" };
  function animateCharts() {
    if (reduced()) return;
    const charts = '[data-testid="stPlotlyChart"] ';
    document.querySelectorAll(charts + ".barlayer .trace").forEach(trace => {
      const info = trace.__data__ && trace.__data__[0] && trace.__data__[0].trace;
      const horizontal = !!info && info.orientation === "h";
      const bars = [...trace.querySelectorAll(".point path")];
      bars.forEach((bar, index) => {
        if (drawn.has(bar)) return;
        // Horizontal bars start from the top (Plotly draws the bottom one
        // first); vertical bars go left to right.
        const order = horizontal ? bars.length - 1 - index : index;
        drawn.add(bar);
        // A bar's outline starts at its base corner: "M base,side V ...".
        const d = bar.getAttribute("d") || "";
        const start = d.match(/^M\s*([-0-9.e]+)[ ,]([-0-9.e]+)/);
        if (!start) return;
        const across = d.match(horizontal ? /H\s*([-0-9.e]+)/ : /V\s*([-0-9.e]+)/);
        if (!across) return;
        const base = parseFloat(horizontal ? start[1] : start[2]);
        const end = parseFloat(across[1]);
        bar.style.transformBox = "fill-box";
        bar.style.transformOrigin = horizontal
          ? (end >= base ? "left center" : "right center")
          : (end <= base ? "center bottom" : "center top");
        bar.animate(
          [{ transform: horizontal ? "scaleX(0)" : "scaleY(0)" },
           { transform: "none" }],
          Object.assign({ delay: Math.min(order * 30, 450) }, GROW));
      });
    });
    document.querySelectorAll(charts + ".scatterlayer .js-line").forEach(line => {
      if (drawn.has(line) || !line.getTotalLength) return;
      drawn.add(line);
      const length = line.getTotalLength();
      if (!length) return;
      line.animate(
        [{ strokeDasharray: length + " " + length, strokeDashoffset: length },
         { strokeDasharray: length + " " + length, strokeDashoffset: 0 }],
        { duration: 1100, easing: "cubic-bezier(.65, 0, .35, 1)" });
    });
    document.querySelectorAll(charts + ".scatterlayer .points path").forEach((point, index) => {
      if (drawn.has(point)) return;
      drawn.add(point);
      point.style.transformBox = "fill-box";
      point.style.transformOrigin = "center";
      point.animate([{ transform: "scale(0)" }, { transform: "none" }],
        { duration: 500, delay: Math.min(index * 8, 700),
          easing: "cubic-bezier(.34, 1.56, .64, 1)", fill: "backwards" });
    });
  }

  // Streamlit draws each icon as a word in its icon font ("warning" in that
  // font is a warning sign). A browser that forces its own font on pages
  // (seen on a Samsung phone with a custom font style) shows the words
  // instead, spilled over the labels beside them. Then each icon shows a
  // plain symbol where one carries meaning, and nothing where it is
  // decoration.
  const ICON_SYMBOLS = {
    keyboard_double_arrow_right: "»", keyboard_double_arrow_left: "«",
    keyboard_arrow_right: "›", keyboard_arrow_left: "‹",
    keyboard_arrow_down: "⌄", keyboard_arrow_up: "⌃",
    expand_more: "⌄", expand_less: "⌃", chevron_right: "›", close: "×",
    warning: "⚠", error: "!", info: "i", check_circle: "✓", check: "✓",
    play_arrow: "▶", play_circle: "▶", pause_circle: "‖",
  };
  // Material icons, and the alert and toast icons that may be one.
  const ICONS = '[data-testid="stIconMaterial"], [data-testid$="DynamicIcon"]';
  let iconsMissing = false;
  function iconFontApplies() {
    // An icon is one em wide in its font; its name in any other font is
    // many times wider.
    const probe = document.createElement("span");
    probe.textContent = "keyboard_double_arrow_right";
    probe.style.cssText = 'position:absolute;visibility:hidden;' +
      'white-space:nowrap;font:20px "Material Symbols Rounded"';
    document.body.appendChild(probe);
    const width = probe.getBoundingClientRect().width;
    probe.remove();
    return width < 40;
  }
  function iconFallback() {
    if (!iconsMissing) return;
    document.querySelectorAll(ICONS).forEach(icon => {
      const name = icon.textContent.trim();
      if (!/^[a-z_]+$/.test(name)) return;   // an emoji icon needs no font
      const symbol = ICON_SYMBOLS[name] || "";
      if (icon.getAttribute("data-m-icon") !== symbol) icon.setAttribute("data-m-icon", symbol);
    });
  }
  // Measure only once the font has loaded (or failed to): until then every
  // browser shows the name in a stand-in font.
  document.fonts.load('20px "Material Symbols Rounded"', "home")
    .catch(() => null)
    .then(() => {
      iconsMissing = !iconFontApplies();
      document.documentElement.classList.toggle("m-no-icons", iconsMissing);
      iconFallback();
    });

  const scan = () => {
    document.querySelectorAll('[data-testid="stMetricValue"]')
      .forEach(animateNumber);
    animateCharts();
    iconFallback();
  };
  new MutationObserver(scan).observe(document.body,
    { childList: true, subtree: true, characterData: true });
  scan();

  return { update };
}

export default function (component) {
  const motion = window.__steamMotion || (window.__steamMotion = createMotion());
  motion.update((component.data && component.data.runs) || []);
}
""".replace("__FAILED__", FAILED_COLOR)

_bubbles_component = st.components.v2.component(
    "job_bubbles",
    js=BUBBLES_JS,
)


@st.fragment(run_every=CHECK_SECONDS)
def job_bubbles():
    """Check the jobs every few seconds and hand their states to the
    browser, which animates the dock (top right of every page)."""
    try:
        latest = latest_runs_now()
        expected = expected_seconds(_run_history())
    except DashboardBusy:
        return

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    _bubbles_component(
        data={"runs": job_states(latest, expected, now)},
        key="job_bubbles",
    )
