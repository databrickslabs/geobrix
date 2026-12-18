"""The two preset leases: every copy of each polygon is the one in `land/sources.py`, and the imagery windows keep to the rules the tiles need."""

import json
import math
import os
import sys
from pathlib import Path

import pytest
from shapely import wkt
from shapely.geometry import box

HERE = Path(os.path.dirname(os.path.abspath(__file__)))
LAKEFLOW = HERE.parent
sys.path.insert(0, str(LAKEFLOW))
sys.path.insert(0, str(LAKEFLOW / "serving"))
sys.path.insert(0, str(HERE))

from land import sources  # noqa: E402

APP_CONFIG = LAKEFLOW.parent.parent.parent / "apps" / "strata" / "config"


def norm(s):
    return " ".join(s.split())


def test_every_copy_of_the_hero_and_of_lease_b_is_the_polygon_of_the_land_task():
    import _gold as GOLD
    import gold_geo as G
    from genie import _space as SP

    for name, want in (("hero", sources.HERO_AOI_WKT), ("escarpment", sources.ESCARPMENT_AOI_WKT)):
        assert GOLD.PRESETS[name] == G.PRESETS[name] == want, name
        assert norm(json.loads((APP_CONFIG / f"{'hero' if name == 'hero' else 'escarpment'}_aoi.json").read_text())["wkt"]) == norm(want), name
    assert SP.HERO_AOI_WKT == sources.HERO_AOI_WKT and SP.ESCARPMENT_AOI_WKT == sources.ESCARPMENT_AOI_WKT


def test_the_two_leases_are_the_same_size_and_apart():
    hero, b = wkt.loads(sources.HERO_AOI_WKT), wkt.loads(sources.ESCARPMENT_AOI_WKT)
    assert b.area == pytest.approx(hero.area, rel=1e-6) and not b.intersects(hero)
    assert hero.distance(b) > 0.03  # more than 3 km of ground between them


def _z12_tiles(bbox):
    """The z12 web tiles `(x, y)` that a lon/lat box meets."""

    def tile(lon, lat):
        n = 2**12
        return int((lon + 180) / 360 * n), int((1 - math.asinh(math.tan(math.radians(lat))) / math.pi) / 2 * n)

    w, s, e, n = bbox
    (x0, y1), (x1, y0) = tile(w, s), tile(e, n)
    return {(x, y) for x in range(x0, x1 + 1) for y in range(y0, y1 + 1)}


def test_the_imagery_windows_cover_their_leases_and_share_no_web_tile():
    """The `naip` tileset is drawn from the two windows, and a tile that both would render is refused. The newest flight of each is
    cut to its window in UTM, so a window's picture runs a few hundred metres past its box at a corner: the test keeps the tile rows
    a margin of 220 m apart, not only the boxes."""
    windows = {w.name: w for w in sources.NAIP_CHANGE_WINDOWS}
    for w in windows.values():
        assert box(*w.bbox).contains(wkt.loads(w.lease_wkt))
    a, b = (_z12_tiles(windows[n].bbox) for n in ("pad_window", "escarpment"))
    assert not a & b
    grown = lambda bb: (bb[0] - 0.002, bb[1] - 0.002, bb[2] + 0.002, bb[3] + 0.002)  # noqa: E731  # about 220 m: a UTM picture is slanted by less
    assert not _z12_tiles(grown(windows["pad_window"].bbox)) & _z12_tiles(grown(windows["escarpment"].bbox))


def test_the_escarpment_window_holds_the_viewshed_of_its_pad_to_the_south_west_and_east():
    """The window is the pad's 10 km ring and a kilometre more, cut at the north by the pad window's tiles."""
    from tiles import _terrain as X

    w, s, e, n = sources.ESCARPMENT_NAIP_BBOX
    lon, lat = X.PAD["lon"], X.PAD["lat"]
    dlat, dlon = 10.0 / 110.574, 10.0 / (111.32 * math.cos(math.radians(lat)))
    assert w <= lon - dlon and e >= lon + dlon and s <= lat - dlat
    assert n < lat + dlat  # the north of the ring is the pad window's ground
