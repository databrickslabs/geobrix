"""The batched MVT pyramid writes the bytes the one-tile-at-a-time pyramid wrote.

``_legacy_pyramid_tiles`` below is the per-tile loop as it stood before the pyramid was batched (a box, a GEOS clip, a
``shapely.ops.transform`` callback and ``encode_layer`` for each tile). Every case runs both and compares the tiles
tuple by tuple: same order, same keys, same bytes. A case the old loop refused must be refused the same way.
"""

import math
import time
import warnings

import pytest

mvt = pytest.importorskip(
    "mapbox_vector_tile",
    reason="mapbox-vector-tile not installed (the lightweight tier or [test] required)",
)
import numpy as np  # noqa: E402
import shapely  # noqa: E402
from shapely.geometry import box  # noqa: E402
from shapely.ops import transform  # noqa: E402

from databricks.labs.gbx.pyvx import _geojson, _mvt  # noqa: E402
from databricks.labs.gbx.pyvx._geom import parse_geom  # noqa: E402
from databricks.labs.gbx.pyvx._props import to_native_props  # noqa: E402


def _legacy_to_tile_local(geom, z, x, y, extent):
    n = 2**z
    lon_min = x / n * 360.0 - 180.0
    lon_scale = extent * n / 360.0

    def _tx(xs, ys, zs=None):
        xs = np.asarray(xs, dtype=float)
        lat = np.clip(
            np.asarray(ys, dtype=float), -_mvt._MAX_MERC_LAT, _mvt._MAX_MERC_LAT
        )
        s = np.sin(np.radians(lat))
        merc = 0.5 - np.log((1.0 + s) / (1.0 - s)) / (4.0 * np.pi)
        return (xs - lon_min) * lon_scale, (merc * n - y) * extent

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        return transform(_tx, geom)


def _legacy_pyramid_tiles(
    geom, attrs, min_z, max_z, layer_name, extent=4096, buffer=64
):
    _mvt.check_zooms(min_z, max_z)
    shp = geom if isinstance(geom, shapely.Geometry) else parse_geom(geom)
    if shp is None or shp.is_empty:
        return
    props = to_native_props(attrs)
    spans = _mvt.tile_spans(shp, min_z, max_z)
    for z in range(min_z, max_z + 1):
        xr, yr = spans[z]
        for x in xr:
            for y in yr:
                minx_t, miny_t, maxx_t, maxy_t = _mvt._tile_bounds(z, x, y)
                bx = (maxx_t - minx_t) * (buffer / extent)
                by = (maxy_t - miny_t) * (buffer / extent)
                tb = box(minx_t - bx, miny_t - by, maxx_t + bx, maxy_t + by)
                clipped = shp.intersection(tb)
                if clipped.is_empty:
                    continue
                local = _legacy_to_tile_local(clipped, z, x, y, extent)
                blob = _mvt.encode_layer(
                    [{"geometry": local, "properties": props}], layer_name, extent
                )
                yield (z, x, y, blob)


PROPS = {
    "name": "a b",
    "n": 42,
    "f": 3.5,
    "ok": True,
    "none": None,
    "time": 1_421_280_000_000,
    "big": 2**40,
}

GEOMS = {
    "point": "POINT (-73.985 40.755)",
    "point_z": "POINT Z (-73.985 40.755 12)",
    "point_origin": "POINT (0 0)",
    "point_pole": "POINT (10 89.5)",
    "point_south_pole": "POINT (-170 -89.9)",
    "point_dateline": "POINT (179.9999 10)",
    "multipoint": "MULTIPOINT ((-73.99 40.75), (-73.98 40.76), (-73.5 40.9))",
    "line": "LINESTRING (-74.3 40.4, -73.9 40.7, -73.6 41.0)",
    "line_z": "LINESTRING Z (-74.3 40.4 1, -73.9 40.7 2, -73.6 41.0 3)",
    "polygon_z": "POLYGON Z ((-74.2 40.5 1, -73.7 40.5 2, -73.7 40.9 3, -74.2 40.9 4, -74.2 40.5 1))",
    "multiline": "MULTILINESTRING ((-74 40.5, -73.9 40.6), (-73.8 40.7, -73.6 40.9, -73.7 40.95))",
    "polygon": "POLYGON ((-74.2 40.5, -73.7 40.5, -73.7 40.9, -74.2 40.9, -74.2 40.5))",
    "polygon_hole": (
        "POLYGON ((-74.2 40.5, -73.7 40.5, -73.7 40.9, -74.2 40.9, -74.2 40.5),"
        " (-74.0 40.6, -73.9 40.6, -73.9 40.7, -74.0 40.7, -74.0 40.6))"
    ),
    "polygon_cw": "POLYGON ((-74.2 40.5, -74.2 40.9, -73.7 40.9, -73.7 40.5, -74.2 40.5))",
    "multipolygon": (
        "MULTIPOLYGON (((-74.2 40.5, -74.0 40.5, -74.0 40.7, -74.2 40.7, -74.2 40.5)),"
        " ((-73.9 40.8, -73.7 40.8, -73.7 40.95, -73.9 40.95, -73.9 40.8)))"
    ),
    "world_box": "POLYGON ((-179 -80, 179 -80, 179 80, -179 80, -179 -80))",
    "grid_aligned": "POLYGON ((0 0, 11.25 0, 11.25 -11.25, 0 -11.25, 0 0))",
}


def _run(fn, *a, **k):
    try:
        return ("ok", list(fn(*a, **k)))
    except Exception as e:  # a refusal must match too
        return ("raise", type(e).__name__, str(e))


def _same(geom, attrs, lo, hi, layer="layer", extent=4096, **kw):
    want = _run(_legacy_pyramid_tiles, geom, attrs, lo, hi, layer, extent, **kw)
    got = _run(_mvt.pyramid_tiles, geom, attrs, lo, hi, layer, extent, **kw)
    assert got == want
    return want


@pytest.mark.parametrize("name", sorted(GEOMS))
@pytest.mark.parametrize("zooms", [(0, 3), (9, 12), (14, 14)])
def test_pyramid_bytes_equal_the_per_tile_loop(name, zooms):
    want = _same(GEOMS[name], PROPS, *zooms)
    # the world box over z9 and up is over the tile cap: both loops refuse it alike
    assert want[0] == ("raise" if name == "world_box" and zooms[0] >= 9 else "ok")


@pytest.mark.parametrize("name", ["point", "line", "polygon_hole", "multipolygon"])
@pytest.mark.parametrize("extent", [256, 512, 4096, 8192])
@pytest.mark.parametrize("buffer", [0, 4, 64, 300])
def test_extent_and_buffer(name, extent, buffer):
    _same(GEOMS[name], PROPS, 9, 11, "pickups", extent, buffer=buffer)


def test_a_feature_of_more_tiles_than_one_batch_keeps_order_and_bytes():
    # the world box at z0-7 is up to 21,845 tiles over 8 zooms: several batches, and a batch that spans zooms
    want = _same(GEOMS["world_box"], {"id": 1}, 0, 7)
    assert want[0] == "ok" and len(want[1]) > 3 * 4096


def test_a_long_line_over_many_tiles_of_one_zoom():
    _same("LINESTRING (-179 -60, 179 60)", {"id": 1}, 6, 8)


def test_the_properties_are_read_once_and_land_in_every_tile():
    want = _same(GEOMS["polygon"], PROPS, 8, 9)
    tile = mvt.decode(want[1][0][3])["layer"]["features"][0]["properties"]
    assert tile["name"] == "a b" and tile["n"] == 42 and "none" not in tile


@pytest.mark.parametrize(
    "value",
    [
        None,
        "POINT EMPTY",
        "POLYGON EMPTY",
        b"",
    ],
)
def test_no_geometry_gives_no_tiles(value):
    want = _run(_legacy_pyramid_tiles, value, {}, 0, 2, "layer", 4096)
    got = _run(_mvt.pyramid_tiles, value, {}, 0, 2, "layer", 4096)
    assert got == want


def test_a_pyramid_over_the_cap_raises_before_any_tile():
    with pytest.raises(ValueError, match="narrow the zoom range"):
        next(
            _mvt.pyramid_tiles(
                "POLYGON ((-179 -80, 179 -80, 179 80, -179 80, -179 -80))",
                {},
                0,
                11,
                "l",
            )
        )


def test_tiles_come_out_as_python_ints():
    for z, x, y, blob in _mvt.pyramid_tiles("POINT (1 2)", {"a": 1}, 0, 3, "layer"):
        assert type(z) is int and type(x) is int and type(y) is int
        assert type(blob) is bytes


def test_the_tile_pixel_projection_equals_the_callback_form():
    # the helper other code may still call: one geometry, one tile
    geom = shapely.from_wkt(GEOMS["polygon_hole"])
    for z, x, y in [(9, 150, 190), (10, 301, 380), (0, 0, 0), (12, 1206, 1539)]:
        want = _legacy_to_tile_local(geom, z, x, y, 4096)
        got = _mvt._to_tile_local(geom, z, x, y, 4096)
        assert want.equals_exact(got, 0) and want.wkb == got.wkb


def test_the_projection_clamps_the_pole_like_the_callback():
    geom = shapely.from_wkt("LINESTRING (0 89.9, 10 -89.9)")
    assert (
        _legacy_to_tile_local(geom, 2, 1, 1, 4096).wkb
        == _mvt._to_tile_local(geom, 2, 1, 1, 4096).wkb
    )


def test_a_random_corpus_is_byte_identical():
    rng = np.random.default_rng(11)
    for i in range(60):
        lon, lat = rng.uniform(-180, 180), rng.uniform(-85, 85)
        r = 10.0 ** rng.uniform(-4, 0.5)
        kind = i % 4
        if kind == 0:
            g = shapely.Point(lon, lat)
        elif kind == 1:
            g = shapely.LineString(
                [(lon, lat), (lon + r, lat + r / 2), (lon + r / 3, lat + r)]
            )
        elif kind == 2:
            g = shapely.Polygon(
                [(lon, lat), (lon + r, lat), (lon + r, lat + r), (lon, lat + r)]
            )
        else:
            g = shapely.MultiPoint([(lon, lat), (lon + r, lat + r)])
        _same(g.wkb, {"i": i, "f": float(r)}, 8, 11)


# --- the cost: a tile of the MVT pyramid is no dearer than a tile of its GeoJSON peer ---------------------------------


def _points(n):
    rng = np.random.default_rng(3)
    lon = rng.normal(-73.98, 0.05, n)
    lat = rng.normal(40.75, 0.05, n)
    return list(shapely.to_wkb(shapely.points(lon, lat)))


def _per_tile_seconds(fn, wkbs, props):
    best = math.inf
    for _ in range(3):
        tiles = 0
        t0 = time.perf_counter()
        for g in wkbs:
            tiles += sum(1 for _ in fn(g, props))
        best = min(best, (time.perf_counter() - t0) / tiles)
    return best


def test_an_mvt_tile_costs_at_most_a_geojson_tile_over_points():
    """Points over z10-14 one feature at a time, the shape of the row UDTF. Measured 1.95x before the batching;
    the bound has room for a noisy host and still fails the per-tile loop."""
    wkbs, props = _points(400), {"time": 1_421_280_000_000, "fare": 12.5}
    mv = _per_tile_seconds(
        lambda g, p: _mvt.pyramid_tiles(g, p, 10, 14, "pickups"), wkbs, props
    )
    gj = _per_tile_seconds(
        lambda g, p: _geojson.pyramid_tiles(g, p, 10, 14), wkbs, props
    )
    assert mv <= 1.2 * gj, f"mvt {mv * 1e3:.4f} ms a tile, geojson {gj * 1e3:.4f}"
