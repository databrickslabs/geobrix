"""The change act: the choice of the older NAIP vintage, the change rule, and the GeoBrix chain on two synthetic vintages.

The synthetic vintages are a scrub of bright soil with dark shrubs (NDVI about 0.3), an older flight at 1 m and a newer one at
0.6 m in UTM zone 13N. The newer one has a new pad (100 m square, bright and bare) across the seam of two 1024-pixel tiles, and
both have an old pad (bright and bare in both, so not new). numpy is the oracle; the pipeline is GeoBrix.
"""

import json
import os

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin
from shapely import wkb as shp_wkb
from shapely.geometry import box
from shapely.ops import unary_union

import change as C
from land import sources

pytestmark = pytest.mark.filterwarnings("ignore")

UTM = "EPSG:26913"
X0, Y0 = 620000.0, 3540000.0


# --- the vintage ------------------------------------------------------------------------------------------------------------


def _quads(year, west_lon, east_lon, south_lat, north_lat, step=0.0625):
    out, lon = [], west_lon
    while lon < east_lon - 1e-9:
        lat = south_lat
        while lat < north_lat - 1e-9:
            out.append((year, (lon, lat, lon + step, lat + step)))
            lat += step
        lon += step
    return out


def test_the_oldest_vintage_must_cover_the_lease_not_only_meet_the_window():
    # 2011 flew only the quads north of the state line (32.0 N); the hero lease crosses it, so those cover half of it
    items = _quads(2011, -104.0, -103.75, 32.0, 32.0625) + _quads(2012, -104.0, -103.75, 31.875, 32.0625) + _quads(2024, -104.0, -103.75, 31.875, 32.0625)
    assert sources.covering_years(items, sources.HERO_AOI_WKT) == [2012, 2024]


def test_a_vintage_with_three_bands_or_over_the_budget_is_skipped_and_named():
    heads = {2010: (3, 1.0), 2012: (4, 0.1), 2014: (4, 1.0)}
    year, bands, res, est, skipped = sources.pick_vintage([2010, 2012, 2014], heads.get, sources.NAIP_BBOX, 4e9)
    assert (year, bands, res) == (2014, 4, 1.0)
    assert skipped[0] == "2010: 3 bands" and skipped[1].startswith("2012: about") and "over the 4.0 GB" in skipped[1]
    assert est == sources.estimate_bytes(sources.NAIP_BBOX, 1.0)
    newest = sources.pick_vintage([2012, 2014, 2024], {2012: (4, 1.0), 2014: (4, 1.0), 2024: (4, 0.6)}.get, sources.NAIP_BBOX, 4e9, newest=True)
    assert newest[0] == 2024
    with pytest.raises(OSError, match="no NAIP vintage"):
        sources.pick_vintage([2010], heads.get, sources.NAIP_BBOX, 4e9)


def test_the_estimate_is_the_window_at_its_resolution():
    # the pad window is about 10.4 km by 10.0 km: at 1 m and 4 bands about 0.42 GB
    est = sources.estimate_bytes(sources.NAIP_BBOX, 1.0)
    assert 0.38e9 < est < 0.46e9
    assert sources.estimate_bytes(sources.NAIP_BBOX, 0.5) == pytest.approx(4 * est, rel=1e-6)


class _Frame:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


class _FakeNaip:
    """discover and download as NaipDownloader has them: a download writes one small tile per item of the year."""

    def __init__(self, items):
        self.items, self.calls = items, []

    def discover(self, bbox, spark=None):
        return _Frame([{"year": y, "item_bbox": list(bb), "href": f"https://x/{y}/{i}.tif"} for i, (y, bb) in enumerate(self.items)])

    def download(self, bbox, out_dir, year=None, max_mpp=None, spark=None):
        self.calls.append((tuple(bbox), out_dir, year))
        os.makedirs(out_dir, exist_ok=True)
        path = os.path.join(out_dir, f"m_{year}.tif")
        with rasterio.open(path, "w", driver="GTiff", width=8, height=8, count=4, dtype="uint8", crs=UTM, transform=from_origin(X0, Y0, 1, 1)) as d:
            d.write(np.full((4, 8, 8), 100, "uint8"))
        return _Frame([type("R", (), {"is_out_file_valid": True, "out_file_path": path})()])


def test_naip_change_stages_the_oldest_per_window_and_the_newest_over_the_escarpment(tmp_path, monkeypatch):
    monkeypatch.setattr(sources, "_spark", lambda: None)
    hero = _quads(2011, -104.0, -103.75, 32.0, 32.0625) + _quads(2012, -104.0, -103.75, 31.875, 32.0625) + _quads(2024, -104.0, -103.75, 31.875, 32.0625)
    esc = _quads(2012, -104.6875, -104.5, 31.5, 31.6875) + _quads(2020, -104.6875, -104.5, 31.5, 31.6875) + _quads(2024, -104.6875, -104.5, 31.5, 31.6875)
    dl = _FakeNaip(hero + esc)
    files = sources.fetch_naip_change(str(tmp_path), dl=dl, header=lambda y: (4, 1.0 if y < 2018 else 0.6))
    got = sorted(os.path.relpath(f, tmp_path) for f in files)
    assert got == ["escarpment/2012/m_2012.tif", "escarpment/2024/m_2024.tif", "pad_window/2012/m_2012.tif"]
    note = sources.NOTES["naip_change"]
    assert "pad_window 2012: 1 m, 4 bands, 1 files" in note and "escarpment 2024: 0.6 m" in note and "public domain" in note
    assert "naip_change" in sources.SOURCES and sources.SOURCES["naip_change"].fetch is sources.fetch_naip_change


# --- the rule ---------------------------------------------------------------------------------------------------------------


def test_the_rule_finds_a_new_pad_and_not_old_bare_ground_or_scrub():
    bright_new = np.array([215.0, 215.0, 180.0, 215.0, 199.9])
    ndvi_new_max = np.array([-0.01, -0.01, 0.25, 0.10, -0.01])  # a shrub in the fourth block: not bare
    bright_old = np.array([170.0, 200.0, 170.0, 170.0, 170.0])
    ndvi_old_max = np.array([0.25, -0.05, 0.25, 0.25, 0.25])  # the second was bare and bright then: an old pad
    assert C.changed_oracle(bright_new, ndvi_new_max, bright_old, ndvi_old_max).tolist() == [True, False, False, False, False]
    # the older flight's NDVI is offset by NDVI_SHIFT: bare ground of NDVI 0 then counts as greener than bare
    assert not C.changed_oracle(np.array([215.0]), np.array([-0.01]), np.array([200.0]), np.array([-0.0446 + 0.029]))[0]
    assert C.changed_oracle(np.array([215.0]), np.array([-0.01]), np.array([200.0]), np.array([-0.0446 + 0.031]))[0]


def test_the_expressions_name_the_thresholds_and_bind_the_bands():
    env = json.loads(C.brightness_expr())
    assert env == {"calc": "(A + B + C) / 3", "A_index": 0, "A_band": 1, "B_index": 0, "B_band": 2, "C_index": 0, "C_band": 3}
    calc = json.loads(C.changed_expr())["calc"]
    assert "(A >= 200)" in calc and "(B < 0.03)" in calc and "(C >= 185)" in calc and "((D - (-0.0446)) < 0.03)" in calc
    assert json.loads(C.drop_expr())["calc"] == "(A - B) - (-0.0446)"


def test_tile_range_covers_the_box_in_whole_tiles():
    g = C.Grid(X0, Y0, 0.6, 5000, 4000)
    c0, c1, r0, r1 = C.tile_range(g, (X0 + 700, Y0 - 1300, X0 + 1300, Y0 - 100))
    assert (c0, c1, r0, r1) == (1024, 3072, 0, 3072)
    assert C.tile_range(g, (X0 - 50, Y0 - 9999, X0 + 99999, Y0 + 50)) == (0, 5000, 0, 4000)


def test_the_sql_states_the_opening_the_sizes_and_the_metres():
    sql = C.polygons_sql("p", "w", "o", {"pad_window": (2012, 2024)})
    assert "st_buffer(st_buffer(g, -6), 6)" in sql and "st_dwithin(n.g, w.g, 5000)" in sql and "<= 100" in sql
    assert f"{0.5 * C.ACRE_M2:.1f}" in sql and "BETWEEN 1 AND 5" in sql and "('pad_window', 2012, 2024)" in sql
    s = C.summary_sql("o", "s", [C.Lease("hero", "POLYGON((0 0,1 0,1 1,0 0))", "pad_window"), C.Lease("escarpment", "POLYGON((0 0,1 0,1 1,0 0))", "escarpment")], {"pad_window": (2012, 2024)})
    assert "'escarpment', 'POLYGON((0 0,1 0,1 1,0 0))', 'escarpment', NULL, NULL, 'no NAIP of two vintages covers this lease'" in s


# --- the GeoBrix chain on two synthetic vintages (needs GDAL's osgeo: the Docker run with GBX_NATIVE_ROOT) ---------------------


def _osgeo():
    try:
        from databricks.labs.gbx import _osgeo

        _osgeo.bindings("test")
        return True
    except ImportError:
        return False


needs_osgeo = pytest.mark.skipif(not _osgeo(), reason="gbx_rst_mapalgebra, gbx_rst_polygonize and the resample need GDAL's osgeo (the Docker run with GBX_NATIVE_ROOT has it)")

SIDE_M = 921.6  # 1536 pixels at 0.6 m: two tiles of 1024 pixels across, the seam at x = X0 + 614.4
NEW_PAD = (X0 + 564.4, Y0 - 450.0, X0 + 664.4, Y0 - 350.0)  # 100 m square across the tile seam
OLD_PAD = (X0 + 150.0, Y0 - 250.0, X0 + 250.0, Y0 - 150.0)  # bright and bare in both flights


def _scene(res, pads_new, seed, soil, pad, side=SIDE_M, margin=0.0):
    """4 bands (R, G, B, NIR) of scrub at `res`: soil pixels, a shrub (dark, NDVI about 0.3) on 30% of them, and bare bright
    `pad` pixels inside each box of `pads_new`."""
    rng = np.random.default_rng(seed)
    n = int(round((side + 2 * margin) / res))
    x = X0 - margin + (np.arange(n) + 0.5) * res
    y = Y0 + margin - (np.arange(n) + 0.5) * res
    xx, yy = np.meshgrid(x, y)
    a = np.empty((4, n, n), "float32")
    a[:3] = soil[0]
    a[3] = soil[1]
    shrub = rng.random((n, n)) < 0.3
    a[:3, shrub] = 60
    a[3, shrub] = 110
    for b in pads_new:
        inside = (xx >= b[0]) & (xx < b[2]) & (yy >= b[1]) & (yy < b[3])
        a[:3, inside] = pad[0]
        a[3, inside] = pad[1]
    return np.clip(a + rng.normal(0, 2, a.shape), 1, 255).astype("uint8"), from_origin(X0 - margin, Y0 + margin, res, res)


def _write(path, a, tf):
    with rasterio.open(path, "w", driver="GTiff", width=a.shape[2], height=a.shape[1], count=4, dtype="uint8", crs=UTM, transform=tf, tiled=True, blockxsize=256, blockysize=256) as d:
        d.write(a)
    return str(path)


@needs_osgeo
def test_geobrix_finds_the_new_pad_across_a_tile_seam_and_not_the_old_one(spark, tmp_path):
    new, tf_new = _scene(0.6, [NEW_PAD, OLD_PAD], 1, soil=(190, 196), pad=(225, 221))
    old, tf_old = _scene(1.0, [OLD_PAD], 2, soil=(165, 160), pad=(215, 195), margin=20.0)  # the older sensor: NDVI 0.05 lower
    new_p, old_p = _write(tmp_path / "new.tif", new, tf_new), _write(tmp_path / "old.tif", old, tf_old)
    box_utm = C.intersect(C.bounds_of(new_p), C.bounds_of(old_p))
    # the task keeps the blocks in a table and reads them back: the tiles must survive it (bytes, not a worker's temp file)
    C.block_frame(spark, new_p, old_p, box_utm, partitions=2).select("r", "c", "x0", "x1", "y0", "y1", "mask", "drop").write.parquet(str(tmp_path / "blocks"))
    blocks = spark.read.parquet(str(tmp_path / "blocks"))
    edges = blocks.select("c", "x0", "x1").distinct().collect()
    assert sorted((e.c, round(e.x0, 1), round(e.x1, 1)) for e in edges) == [(0, X0, X0 + 614.4), (1024, X0 + 614.4, X0 + SIDE_M)]
    pieces = [shp_wkb.loads(bytes(r.geom_wkb)) for r in C.pieces_frame(blocks).collect()]
    assert pieces
    # the product's part, with shapely: dissolve, open by 6 m, keep from half an acre
    parts = unary_union(pieces)
    opened = parts.buffer(-C.OPEN_M).buffer(C.OPEN_M)
    kept = [g for g in getattr(opened, "geoms", [opened]) if g.area >= C.MIN_ACRES * C.ACRE_M2]
    assert len(kept) == 1, [g.area for g in kept]
    pad = kept[0]
    assert pad.area == pytest.approx(10_000.0, rel=0.08)  # 100 m square, to the 2.4 m block
    assert pad.centroid.distance(box(*NEW_PAD).centroid) < 3.0
    assert not pad.intersects(box(*OLD_PAD))
    # the NDVI drop COG: positive over the new pad (shrubs then, none now), near 0 over the old one
    paths = C.write_block_tiles(blocks, "drop", str(tmp_path / "drop_tiles"), "drop")
    assert len(paths) == 4
    from databricks.labs.gbx.ds._mosaic import mint_vrt

    vrt = mint_vrt(paths, out=str(tmp_path / "drop.vrt"))
    with rasterio.open(vrt) as d:
        a = d.read(1, masked=True)
        assert d.res == (2.4, 2.4)

        def mean_in(b):
            r0, c0 = d.index(b[0] + 5, b[3] - 5)
            r1, c1 = d.index(b[2] - 5, b[1] + 5)
            return float(a[r0:r1, c0:c1].mean())

    assert mean_in(NEW_PAD) > 0.05 and abs(mean_in(OLD_PAD)) < 0.03
    # the numpy oracle on the same scenes agrees with GeoBrix about the new pad
    s = C.spot_check(pad.wkt, [new_p], [old_p], 0.6)
    assert s["flagged_share"] > 0.9 and s["bright_new"] > 215 and s["bright_old"] < 140
