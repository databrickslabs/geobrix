"""TA and Petro truck-parking counts from the brand's own location pages.

A location page says, in prose, "... park with us overnight in one of our 405 truck parking spaces". The count is the
number in front of "truck parking spaces". The page list comes from the All the Places `travelcenters_of_america_us`
locations (`website`), with Thorntons (TA-owned stores the spider mislabels) dropped.

Read `TERMS_NOTE` first. The fetch refuses to run until you pass `accept_terms=True`. Nothing fetched is committed or
republished.
"""

import os
import re
import time

from . import _http

TERMS_NOTE = (
    "The TA / Petro website terms (https://www.ta-petro.com/terms-conditions-web/) say: 'Use any robot, spider or other "
    "automatic device, process or means to access this Website for any purpose, including monitoring or copying any of "
    "the material on this Website' is not allowed, and the site's materials may be retrieved 'solely for your own "
    "personal use'. robots.txt disallows only /bin/, /config/, /install/, /umbraco/ and /views/. Read the terms "
    "yourself; run this only with TA's consent or your own reading of them, once, at a slow pace, keep the pages "
    "private and pass accept_terms=True. Without it, the TA and Petro counts come from the other sources."
)

_SPACES = re.compile(r"(\d[\d,]*)\s+truck\s+parking\s+spaces", re.I)


def location_urls(atp_features):
    """The TA / Petro location page URLs of the ATP features (their `website`), Thorntons dropped, one per page."""
    urls = []
    for ft in atp_features:
        p = ft.get("properties") or {}
        url = p.get("website")
        label = f"{p.get('name', '')} {p.get('brand', '')} {url or ''}".lower()
        if url and "thornton" not in label and url not in urls:
            urls.append(url)
    return urls


def parse_spaces(html):
    """The count in "N truck parking spaces" (a thousands comma is fine), or None when the page has no such phrase."""
    m = _SPACES.search(html or "")
    return int(m.group(1).replace(",", "")) if m else None


def _slug(url):
    return re.sub(r"[^a-z0-9]+", "_", re.sub(r"^https?://", "", url.lower())).strip("_")


def fetch_pages(urls, out_dir, _get=None, pause_s=1.0, accept_terms=False, _sleep=time.sleep):
    """Fetch each page once into `out_dir` (a page already there is reused) and read its count.

    Returns one dict per URL: `url`, `spaces` (int or None), `status` (`ok`, `no_count` or an error text), `path`.
    A failed page is recorded and the rest continue. `pause_s` waits between requests. See `TERMS_NOTE`.
    """
    _get = _get or _http.get
    os.makedirs(out_dir, exist_ok=True)
    rows = []
    for url in urls:
        path = os.path.join(out_dir, _slug(url) + ".html")
        cached = os.path.exists(path)
        if not cached and not accept_terms:
            raise PermissionError(TERMS_NOTE)
        try:
            if cached:
                with open(path, encoding="utf-8") as f:
                    html = f.read()
            else:
                html = _get(url, headers={"Accept": "text/html"}).decode("utf-8", "replace")
                with open(path, "w", encoding="utf-8") as f:
                    f.write(html)
                _sleep(pause_s)
            n = parse_spaces(html)
            rows.append(dict(url=url, spaces=n, status="ok" if n is not None else "no_count", path=path))
        except Exception as e:  # noqa: BLE001 - one failed page must not stop the rest
            rows.append(dict(url=url, spaces=None, status=f"{type(e).__name__}: {e}"[:200], path=None))
    print(f"TA / Petro: {sum(r['spaces'] is not None for r in rows)} of {len(rows)} pages state a count")
    return rows
