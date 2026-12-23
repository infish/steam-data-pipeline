"""Find the running Steam event on the Store's front page (docs/sources.md).

During a seasonal sale the page's description says "The Steam Winter Sale is
on now", and a "takeover" block names the art behind the page. Both must be
there: a game's own advertisement can take over the page too, but it is not
a Steam event.
"""

import html
import logging
import re


NAME_LENGTH = 100  # store_events.name
URL_LENGTH = 500  # store_events.art_url
UNKNOWN_PAGE_LENGTH = 2000

DESCRIPTION = re.compile(r'<meta name="Description" content="[^"]*">', re.I)
# The page's body from its start to the first list of games: a few KB of the
# 1.3 MB page, with the art in it.
TOP_OF_PAGE = re.compile(
    r'<div class="home_page_body_ctn.*?(?=<div class="main_content_ctn|\Z)',
    re.S,
)
TOP_LENGTH = 20_000
EVENT_NAME = re.compile(r'content="(?:The )?([^"]+?) is on now\b')
ART = r'class="{}"[^>]*?url\(\s*[\'"]?([^\'")\s]+)'
STEAM_IMAGE = re.compile(
    r"https://(?:[a-z0-9-]+\.)+steamstatic\.com/[A-Za-z0-9._/?=&%-]+"
)


def is_steam_image(url):
    """Whether url is a plain https address on Steam's picture servers. The
    dashboard puts it in a page's CSS, so nothing else may pass."""
    return (isinstance(url, str) and len(url) <= URL_LENGTH
            and STEAM_IMAGE.fullmatch(url) is not None)


def front_page_excerpt(page):
    """The parts of the page parse_front_page reads, for the raw layer. An
    excerpt's excerpt is the same, so stored ones can be read again."""
    top = TOP_OF_PAGE.search(page)

    if top is None:
        return page[:UNKNOWN_PAGE_LENGTH]

    description = DESCRIPTION.search(page)
    return "\n".join((
        description.group(0) if description else "",
        top.group(0)[:TOP_LENGTH].rstrip(),
    ))


def parse_front_page(page):
    """The running event as {name, art_url, art_mobile_url}, or None.

    Raises ValueError when the page is not the Store's front page as we know
    it, so that "no event" is only ever said about a page that was read.
    """
    if TOP_OF_PAGE.search(page) is None:
        raise ValueError("the page does not look like Steam's front page")

    description = DESCRIPTION.search(page)
    name = EVENT_NAME.search(description.group(0)) if description else None
    art_url = _art(page, "page_background_holder")

    if name is None or art_url is None:
        if name is not None or art_url is not None:
            # Perhaps an event presented in a new way; the raw layer keeps
            # the excerpt to look at.
            logging.info(
                "Steam's front page has %s; not treated as a Steam event",
                "art but no event name" if name is None
                else "an event name but no usable art",
            )
        return None

    name = html.unescape(name.group(1)).strip()

    if len(name) > NAME_LENGTH:
        return None

    return {
        "name": name,
        "art_url": art_url,
        "art_mobile_url": _art(page, "page_background_holder_mobile"),
    }


def _art(page, css_class):
    match = re.search(ART.format(css_class), page)
    url = html.unescape(match.group(1)) if match else None
    return url if is_steam_image(url) else None
