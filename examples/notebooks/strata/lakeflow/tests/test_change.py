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
import rasterio.transform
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
    assert est == sources.approx_bytes(sources.NAIP_BBOX, 1.0)
    newest = sources.pick_vintage([2012, 2014, 2024], {2012: (4, 1.0), 2014: (4, 1.0), 2024: (4, 0.6)}.get, sources.NAIP_BBOX, 4e9, newest=True)
    assert newest[0] == 2024
    with pytest.raises(OSError, match="no NAIP vintage"):
        sources.pick_vintage([2010], heads.get, sources.NAIP_BBOX, 4e9)


def test_the_estimate_is_the_window_at_its_resolution():
    # the pad window is about 10.4 km by 10.0 km: at 1 m and 4 bands about 0.42 GB (an estimate: the 2012 flight took 461 MB)
    est = sources.approx_bytes(sources.NAIP_BBOX, 1.0)
    assert 0.38e9 < est < 0.46e9
    assert sources.approx_bytes(sources.NAIP_BBOX, 0.5) == pytest.approx(4 * est, rel=1e-6)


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
    esc = _quads(2012, -104.0, -103.6875, 31.75, 31.9375) + _quads(2020, -104.0, -103.6875, 31.75, 31.9375) + _quads(2024, -104.0, -103.6875, 31.75, 31.9375)
    dl = _FakeNaip(hero + esc)
    files = sources.fetch_naip_change(str(tmp_path), dl=dl, header=lambda y: (4, 1.0 if y < 2018 else 0.6))
    got = sorted(os.path.relpath(f, tmp_path) for f in files)
    assert got == ["escarpment/2012/m_2012.tif", "escarpment/2024/m_2024.tif", "pad_window/2012/m_2012.tif"]
    note = sources.NOTES["naip_change"]
    assert "pad_window 2012: 1 m, 4 bands, 1 files" in note and "escarpment 2024: 0.6 m" in note and "public domain" in note
    assert "naip_change" in sources.SOURCES and sources.SOURCES["naip_change"].fetch is sources.fetch_naip_change


def _window_tif(path, bbox):
    """A 4-band tile in UTM whose extent is the UTM box of a lon/lat window: files cut to that window."""
    from rasterio.warp import transform_bounds

    x0, y0, x1, y1 = transform_bounds("EPSG:4326", UTM, *bbox)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with rasterio.open(path, "w", driver="GTiff", width=4, height=4, count=4, dtype="uint8", crs=UTM, transform=rasterio.transform.from_bounds(x0, y0, x1, y1, 4, 4)) as d:
        d.write(np.full((4, 4, 4), 100, "uint8"))


def test_naip_change_keeps_the_window_that_did_not_move_and_fetches_the_one_that_did(tmp_path, monkeypatch):
    """The land task swaps the whole `naip_change` folder. Moving Lease B must leave Lease A's imagery as it was, and fetch only Lease B's."""
    monkeypatch.setattr(sources, "_spark", lambda: None)
    raw = tmp_path / "raw"
    old_b = (-104.73, 31.505, -104.49, 31.71)  # where Lease B was
    a, b = {w.name: w for w in sources.NAIP_CHANGE_WINDOWS}["pad_window"], {w.name: w for w in sources.NAIP_CHANGE_WINDOWS}["escarpment"]
    _window_tif(str(raw / "naip_change" / "pad_window" / "2012" / "kept.tif"), a.bbox)
    _window_tif(str(raw / "naip_change" / "escarpment" / "2012" / "old.tif"), old_b)
    _window_tif(str(raw / "naip_change" / "escarpment" / "2024" / "old.tif"), old_b)
    stage = raw / ".tmp" / "naip_change-ab12cd34" / "new"
    stage.mkdir(parents=True)
    esc = _quads(2012, -104.0, -103.6875, 31.75, 31.9375) + _quads(2024, -104.0, -103.6875, 31.75, 31.9375)
    dl = _FakeNaip(esc)
    files = sources.fetch_naip_change(str(stage), dl=dl, header=lambda y: (4, 1.0 if y < 2018 else 0.6))
    got = sorted(os.path.relpath(f, stage) for f in files)
    assert got == ["escarpment/2012/m_2012.tif", "escarpment/2024/m_2024.tif", "pad_window/2012/kept.tif"]
    assert [tuple(c[0]) for c in dl.calls] == [tuple(b.bbox), tuple(b.bbox)]  # only Lease B's window was fetched, both flights
    assert "pad_window: kept the 1 files" in sources.NOTES["naip_change"] and "escarpment 2024: 0.6 m" in sources.NOTES["naip_change"]
    # a window of the right files is kept, files of an older place or too few years are not
    prev = str(raw / "naip_change")
    assert sources._kept_window(prev, a) and not sources._kept_window(prev, b)
    assert sources._previous_naip_change(str(stage)) == prev and sources._previous_naip_change(str(tmp_path)) is None


def test_the_land_task_does_not_keep_a_naip_change_copy_cut_to_a_window_that_moved(tmp_path, monkeypatch):
    """`keep_decision` keeps a valid copy younger than max_age_days. A copy of the escarpment's old window is valid and young, and the
    raster task then finds no file under Lease B's new one: the copy is kept only when each window's files are cut to it now."""
    from datetime import datetime, timezone

    from land import land_task

    monkeypatch.setattr(sources, "validator_for", lambda spec: (lambda path: True))  # the 4 x 4 pixel test files are not real flights
    raw = tmp_path / "raw"
    wins = {w.name: w for w in sources.NAIP_CHANGE_WINDOWS}
    old_b = (-104.73, 31.505, -104.49, 31.71)

    def make(esc_bbox):
        for p in raw.glob("naip_change/**/*.tif"):
            p.unlink()
        _window_tif(str(raw / "naip_change" / "pad_window" / "2012" / "a.tif"), wins["pad_window"].bbox)
        for y in ("2012", "2024"):
            _window_tif(str(raw / "naip_change" / "escarpment" / y / "b.tif"), esc_bbox)

    def row():
        size = sum(f.stat().st_size for f in raw.glob("naip_change/**/*.tif"))
        return {"status": "fresh", "path": str(raw / "naip_change"), "bytes": size, "sha256": "x", "fetched_at": datetime(2026, 12, 11, tzinfo=timezone.utc), "note": ""}

    spec = sources.SOURCES["naip_change"]
    now = datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc)
    make(old_b)
    assert land_task.keep_decision(spec, row(), str(raw), 7.0, now) is None
    make(wins["escarpment"].bbox)
    assert land_task.keep_decision(spec, row(), str(raw), 7.0, now) is not None


# --- the rule ---------------------------------------------------------------------------------------------------------------

CAL = C.Calibration("pad_window", -0.0446, 185.0, 200.0, 0.7, 100, 1000, "20120811", "20240908")


def test_the_rule_finds_a_new_pad_and_not_old_bare_ground_scrub_or_missing_data():
    bright_new = np.array([215.0, 215.0, 180.0, 215.0, 199.9, 215.0])
    ndvi_new_max = np.array([-0.01, -0.01, 0.25, 0.10, -0.01, -0.01])  # a shrub in the fourth block: not bare
    bright_old = np.array([170.0, 200.0, 170.0, 170.0, 170.0, np.nan])  # no older pixel under the sixth
    ndvi_old_max = np.array([0.25, -0.05, 0.25, 0.25, 0.25, np.nan])  # the second was bare and bright then: an old pad
    got = C.changed_oracle(bright_new, ndvi_new_max, bright_old, ndvi_old_max, CAL).tolist()
    assert got == [True, False, False, False, False, False]
    # the older flight's NDVI is offset by the shift: bare ground of NDVI 0 then counts as greener than bare
    assert not C.changed_oracle(np.array([215.0]), np.array([-0.01]), np.array([200.0]), np.array([-0.0446 + 0.029]), CAL)[0]
    assert C.changed_oracle(np.array([215.0]), np.array([-0.01]), np.array([200.0]), np.array([-0.0446 + 0.031]), CAL)[0]


def test_the_expressions_carry_the_lease_thresholds_and_bind_the_bands():
    env = json.loads(C.brightness_expr())
    assert env == {"calc": "(A + B + C) / 3", "A_index": 0, "A_band": 1, "B_index": 0, "B_band": 2, "C_index": 0, "C_band": 3}
    cal = CAL._replace(bright_old_min=187.14583, bright_new_min=210.75)
    calc = json.loads(C.changed_expr(cal))["calc"]
    assert "(A >= 210.75)" in calc and "(B < 0.03)" in calc and "(C >= 187.1458)" in calc and "((D - (-0.0446)) < 0.03)" in calc
    assert json.loads(C.drop_expr(cal))["calc"] == "(A - B) - (-0.0446)"
    assert json.loads(C.bare_expr(-0.03))["calc"] == "(A < 0.03) * ((B - (-0.03)) < 0.03)"


def test_the_histogram_quantile_and_rank_are_the_data_s():
    rng = np.random.default_rng(4)
    v = rng.normal(150, 20, 200_000)
    n, lo, hi = C.BRIGHT_HIST
    h, _ = np.histogram(v, bins=n, range=(lo, hi))
    for q in (0.1, 0.5, 0.75, 0.99):
        assert C.hist_quantile(h, lo, hi, q) == pytest.approx(np.quantile(v, q), abs=0.3)
    assert C.hist_rank(h, lo, hi, 170.0) == pytest.approx((v < 170.0).mean(), abs=0.003)
    assert C.hist_rank(h, lo, hi, -5) == 0.0 and C.hist_rank(h, lo, hi, 999) == 1.0
    with pytest.raises(ValueError):
        C.hist_quantile(np.zeros(n), lo, hi, 0.5)


def test_the_bar_is_carried_by_rank_from_the_older_to_the_newer_flight():
    n, lo, hi = C.BRIGHT_HIST
    rng = np.random.default_rng(5)
    ref_old = rng.normal(170, 15, 100_000)  # the reference lease, older flight
    old = rng.normal(150, 15, 100_000)  # another lease, same older flight
    new = 0.8 * old + 10  # its newer flight is darker: the same ground, another scale

    def hist(a):
        return np.histogram(a, bins=n, range=(lo, hi))[0]

    old_bar, new_bar, rank = C.bars(hist(ref_old), hist(old), hist(new))
    assert old_bar == pytest.approx(np.quantile(ref_old, C.BRIGHT_QUANTILE), abs=0.3)
    assert rank == pytest.approx((old < old_bar).mean(), abs=0.003)
    assert new_bar == pytest.approx(0.8 * old_bar + 10, abs=0.5)  # quantile matching recovers the scale


def test_the_flight_day_comes_from_the_file_name():
    assert C.flight_dates(["/x/m_3110303_ne_13_1_20120811.tif", "/y/m_3110304_nw_13_1_20120811.tif"]) == ["20120811"]
    assert C.flight_dates(["/x/a_20240908.tif", "/x/b_20240826.tif", "/x/c.tif"]) == ["20240826", "20240908", "unknown"]


def _flight(path, x0, y0, res, w, h):
    with rasterio.open(path, "w", driver="GTiff", width=w, height=h, count=4, dtype="uint8", crs=UTM, transform=from_origin(x0, y0, res, res)) as d:
        d.write(np.full((4, h, w), 100, "uint8"))
    return str(path)


def test_the_newer_grid_is_the_finest_that_covers_the_lease_not_the_most_files(tmp_path):
    # four 0.3 m files in the north, one 0.6 m file over the lease, one 0.3 m file over half of it
    north = [_flight(tmp_path / f"n{i}.tif", X0 + 300 * i, Y0 + 2000, 0.3, 1000, 1000) for i in range(4)]
    tx = _flight(tmp_path / "tx.tif", X0, Y0, 0.6, 2000, 2000)
    half = _flight(tmp_path / "half.tif", X0, Y0, 0.3, 1000, 4000)
    lease = (X0 + 100, Y0 - 1100, X0 + 1000, Y0 - 100)
    assert C.lease_grid_files(north + [tx, half], lease, (X0 - 10, Y0 - 1200, X0 + 2000, Y0 + 3000)) == ([tx], 0.6)
    # a lease across the line, that no one pixel size covers: every file that meets it, at the coarsest size (the task mosaics them)
    across = (X0 + 100, Y0 - 100, X0 + 1000, Y0 + 2500)
    files, res = C.lease_grid_files(north + [tx], across, across)
    assert res == 0.6 and tx in files and set(north) & set(files)
    with pytest.raises(RuntimeError, match="meets the lease"):
        C.lease_grid_files(north, (X0 + 9000, Y0 - 9000, X0 + 9100, Y0 - 8900), (X0 + 9000, Y0 - 9000, X0 + 9100, Y0 - 8900))


def _hist(rng, m, sd=10):
    n, lo, hi = C.BRIGHT_HIST
    return np.histogram(rng.normal(m, sd, 50_000), bins=n, range=(lo, hi))[0]


def test_one_older_flight_shares_its_bar_only_where_the_rank_agrees():
    rng = np.random.default_rng(6)
    q75 = 0.674  # the 0.75 quantile of a normal, in standard deviations
    flights = {"pad_window": ["20120811"], "escarpment": ["20120811"]}
    # the same ground in both leases: the bar is shared, at rank 0.75 in both
    same = {"pad_window": (_hist(rng, 180), _hist(rng, 200)), "escarpment": (_hist(rng, 181), _hist(rng, 130))}
    bars, sources = C.older_bars(same, flights)
    assert bars["pad_window"] == bars["escarpment"] == pytest.approx(180 + q75 * 10, abs=0.5)
    assert sources["escarpment"].startswith("shared from pad_window") and "reference" in sources["pad_window"]
    # darker ground in the escarpment: the shared bar would sit at rank ~1.0 there, so it takes its own
    dark = {"pad_window": (_hist(rng, 180), _hist(rng, 200)), "escarpment": (_hist(rng, 150), _hist(rng, 130))}
    bars, sources = C.older_bars(dark, flights)
    assert bars["escarpment"] == pytest.approx(150 + q75 * 10, abs=0.5) and "own" in sources["escarpment"] and "rank" in sources["escarpment"]
    # different days, or a lease of two flights (across the state line): each its own
    bars, sources = C.older_bars(same, {"pad_window": ["20140510"], "escarpment": ["20140912"]})
    assert bars["escarpment"] == pytest.approx(181 + q75 * 10, abs=0.5) and "differ" in sources["escarpment"]
    bars, _ = C.older_bars(dark, {"pad_window": ["20140510", "20140512"], "escarpment": ["20140510", "20140512"]})
    assert bars["escarpment"] != bars["pad_window"]
    # another quantile moves the bar
    bars80, _ = C.older_bars(same, flights, q=0.80)
    assert bars80["pad_window"] == pytest.approx(180 + 0.8416 * 10, abs=0.5)


def test_otsu_splits_soil_from_caliche():
    n, lo, hi = C.BRIGHT_HIST
    rng = np.random.default_rng(7)
    v = np.concatenate([rng.normal(150, 8, 75_000), rng.normal(205, 6, 25_000)])  # bare soil, then the bright caliche
    value, rank = C.otsu_rank(np.histogram(v, bins=n, range=(lo, hi))[0], lo, hi)
    assert 165 < value < 190 and rank == pytest.approx(0.75, abs=0.02)


def test_the_check_fails_on_missing_data_not_open():
    nan = float("nan")
    empty = {"flagged_share": nan, "bright_new": nan, "bright_old": nan, "ndvi_drop": nan, "blocks": 0}
    assert C.spot_verdict(empty, 0.02, CAL)  # all NaN: fails
    assert C.spot_verdict({**empty, "blocks": 5, "flagged_share": 1.0, "bright_new": 220.0, "bright_old": 150.0, "ndvi_drop": 0.02}, None, CAL)
    ok = {"flagged_share": 0.99, "bright_new": 218.0, "bright_old": 146.0, "ndvi_drop": 0.0203, "blocks": 27817}
    assert C.spot_verdict(ok, 0.0203, CAL) == []
    assert C.spot_verdict({**ok, "flagged_share": 0.5}, 0.0203, CAL)
    assert C.spot_verdict({**ok, "bright_new": 150.0}, 0.0203, CAL)
    assert C.spot_verdict(ok, 0.05, CAL)
    # as bright then as now, each against its own bar: not new, whatever the share of flagged blocks
    assert any("not brighter" in f for f in C.spot_verdict({**ok, "bright_new": 205.0, "bright_old": 192.0}, 0.0203, CAL))
    assert C.spot_verdict({**ok, "bright_new": 205.0, "bright_old": 180.0}, 0.0203, CAL) == []


def test_the_spot_check_of_a_polygon_with_no_older_pixel_fails(tmp_path):
    new = _write(tmp_path / "new.tif", *_scene(0.6, [NEW_PAD], 1, soil=(190, 196), pad=(225, 221)))
    a, tf = _scene(1.0, [], 2, soil=(165, 160), pad=(0, 0), margin=20.0)
    old = _write(tmp_path / "old.tif", np.zeros_like(a), tf)  # the older flight has no pixel there
    s = C.spot_check(box(*NEW_PAD).wkt, [new], [old], 0.6, CAL)
    assert s["blocks"] == 0 and C.spot_verdict(s, 0.1, CAL)


def test_the_recount_allows_only_borderline_differences():
    s = {"disturbed_acres_new": 308.92, "new_pads": 49, "pads_without_well_100m": 5}
    assert C.recount_verdict(s, {"acres": 309.02, "pads": 49, "no_well": 5, "borderline": 0}) == []
    assert C.recount_verdict(s, {"acres": 309.02, "pads": 50, "no_well": 5, "borderline": 1}) == []
    assert C.recount_verdict(s, {"acres": 309.02, "pads": 51, "no_well": 5, "borderline": 1})
    assert C.recount_verdict(s, {"acres": 330.0, "pads": 49, "no_well": 5, "borderline": 0})


def test_the_recorded_calls_are_the_ones_the_task_runs():
    calls = C.made_by(CAL, "/v/new.vrt", "/v/old.vrt", 2.4, "/v/drop.cog", "shared from pad_window (one flight, 20120811)", "POLYGON((0 0,1 0,1 1,0 0))")
    assert C.changed_expr(CAL) in calls["mask"] and "rx.rst_threshold(" in calls["mask"]
    assert calls["polygons"] == "rx.rst_polygonize(blocks.select('r', 'c', 'x0', 'x1', 'y0', 'y1', 'mask'), 'mask', 1, 4)"
    assert C.POLYGONIZE == ("mask", 1, 4) and C.EDGES == ["r", "c", "x0", "x1", "y0", "y1"]
    assert "rx.rst_resample_to_res(rx.rst_ndvi(<flight>, 1, 4), 2.4, 2.4, 'max')" in calls["blocks"]
    assert C.drop_expr(CAL) in calls["drop"] and "/v/drop.cog" in calls["ndvi_drop"]
    assert "older bar 185 (shared from pad_window (one flight, 20120811))" in calls["calibrate"] and "newer bar 200" in calls["calibrate"]
    assert "rx.rst_clip(" in calls["coverage"] and "POLYGON((0 0,1 0,1 1,0 0))" in calls["coverage"] and "mosaic" not in calls
    with_mosaic = C.made_by(CAL, "/v/new.vrt", "/v/old.vrt", 2.4, "/v/drop.cog", "x", "POLYGON((0 0,1 0,1 1,0 0))", mosaic="rx.rst_frombands(...)")
    assert with_mosaic["mosaic"].startswith("rx.rst_frombands(...)")
    # one entry per output, in order, each the steps that make it
    out = C.calls_by_output(with_mosaic, "escarpment")
    assert [o for o, _ in out] == ["change_calibration", "change_pieces", "ndvi_drop_escarpment.cog", "change_polygons.ndvi_drop"]
    assert out[0][1].startswith("mosaic: rx.rst_frombands(...)") and " | coverage: rx.rst_histogram(" in out[0][1]
    assert out[1][1] == f"mask: {calls['mask']} | polygons: {calls['polygons']}"
    assert C.CALLS_TYPE == "array<struct<output:string,call:string>>"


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
    part = C.summary_sql("o", "s", [C.Lease("hero", "POLYGON((0 0,1 0,1 1,0 0))", "pad_window")], {"pad_window": (2012, 2024)}, {"pad_window": 0.58})
    assert "both flights cover 58% of this lease; change is found only there" in part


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


# 10 m bare roads in both flights, most of the stable bare ground (the old pad is the rest): the bar sits on the roads
ROADS = [(X0, Y0 + top - 10.0, X0 + SIDE_M, Y0 + top) for top in (-40.0, -110.0, -290.0, -520.0, -580.0, -620.0)]
GAP = (X0 + 700.0, Y0 - 900.0, X0 + 900.0, Y0 - 700.0)  # the older flight has no pixel here; the newer has a pad
GAP_PAD = (X0 + 750.0, Y0 - 850.0, X0 + 850.0, Y0 - 750.0)


def _paint(a, tf, boxes, value):
    from rasterio.transform import rowcol

    for b in boxes:
        r0, c0 = rowcol(tf, b[0], b[3])
        r1, c1 = rowcol(tf, b[2], b[1])
        a[:, max(r0, 0):max(r1, 0), max(c0, 0):max(c1, 0)] = np.array(value, "uint8")[:, None, None]
    return a


@needs_osgeo
def test_geobrix_finds_the_new_pad_across_a_tile_seam_with_thresholds_from_the_pixels(spark, tmp_path):
    new, tf_new = _scene(0.6, [NEW_PAD, OLD_PAD, GAP_PAD], 1, soil=(190, 196), pad=(225, 221))
    old, tf_old = _scene(1.0, [OLD_PAD], 2, soil=(165, 160), pad=(215, 195), margin=20.0)  # the older sensor: NDVI lower
    new = _paint(new, tf_new, ROADS, (205, 205, 205, 203))
    old = _paint(old, tf_old, ROADS, (180, 180, 180, 170))
    old = _paint(old, tf_old, [GAP], (0, 0, 0, 0))
    # the old pad has every other older pixel missing (black, as at the edge of a flight): a block's brightness is of its valid
    # pixels only, so the old pad is still bright then and is not new
    r0, c0 = rasterio.transform.rowcol(tf_old, OLD_PAD[0], OLD_PAD[3])
    r1, c1 = rasterio.transform.rowcol(tf_old, OLD_PAD[2], OLD_PAD[1])
    old[:, r0:r1, c0:c1:2] = 0
    new_p, old_p = _write(tmp_path / "new.tif", new, tf_new), _write(tmp_path / "old.tif", old, tf_old)
    box_utm = C.intersect(C.bounds_of(new_p), C.bounds_of(old_p))
    # the task keeps the blocks in a table and reads them back: the tiles must survive it (bytes, not a worker's temp file)
    C.block_frame(spark, new_p, old_p, box_utm, partitions=2).write.parquet(str(tmp_path / "blocks"))
    blocks = spark.read.parquet(str(tmp_path / "blocks"))
    edges = blocks.select("c", "x0", "x1").distinct().collect()
    assert sorted((e.c, round(e.x0, 1), round(e.x1, 1)) for e in edges) == [(0, X0, X0 + 614.4), (1024, X0 + 614.4, X0 + SIDE_M)]
    # the tiles named by their offsets (the scale tier's read: virtual tiles from the raster_gbx reader, no task cuts the whole
    # mosaic) give the same blocks as the tiles cut by gbx_rst_tooverlappingtiles
    by_window = C.block_frame(spark, new_p, old_p, None, partitions=2, windows=[(0, 0), (1024, 0), (0, 1024), (1024, 1024)])
    a = {(r.r, r.c): r for r in blocks.select("r", "c", "x0", "y1", "bright_new", "ndvi_old_max").collect()}
    b = {(r.r, r.c): r for r in by_window.select("r", "c", "x0", "y1", "bright_new", "ndvi_old_max").collect()}
    assert set(a) == set(b) and len(a) == 4
    for k in a:
        assert (a[k].x0, a[k].y1) == (b[k].x0, b[k].y1)
        for col in ("bright_new", "ndvi_old_max"):
            assert _pixels(a[k][col]) == pytest.approx(_pixels(b[k][col]), nan_ok=True), (k, col)
    # the whole chain of each tile in one Python call (tile_chain) gives the same blocks, pixel for pixel, for both reads
    for fused, chain in ((C.block_frame(spark, new_p, old_p, None, partitions=2, windows=[(0, 0), (1024, 0), (0, 1024), (1024, 1024)], fused=True), by_window),
                         (C.block_frame(spark, new_p, old_p, box_utm, partitions=2, fused=True), blocks)):  # fmt: skip
        # one call a batch, not the Column chain: the fused plan is the Arrow map, with none of the chain's Python steps
        plan = fused._jdf.queryExecution().executedPlan().toString()
        assert "MapInArrow" in plan and not any(f"gbx_rst_{n}(" in plan for n in ("ndvi", "mapalgebra", "resample_to_res", "align_to")), plan
        f = {(r.r, r.c): r for r in fused.collect()}
        w = {(r.r, r.c): r for r in chain.collect()}
        assert set(f) == set(w) and len(f) == 4 and fused.columns == chain.columns
        for k in w:
            assert [f[k][e] for e in C.EDGES] == [w[k][e] for e in C.EDGES]
            for col in C.BLOCK_COLS:
                assert _pixels(f[k][col]) == pytest.approx(_pixels(w[k][col]), nan_ok=True), (k, col)
    # the share of a lease both flights cover: the whole scene less the gap (200 m square) of the older flight
    from rasterio.warp import transform_geom
    from shapely.geometry import mapping, shape

    lease = shape(transform_geom(UTM, "EPSG:4326", mapping(box(X0 + 1, Y0 - SIDE_M + 1, X0 + SIDE_M - 1, Y0 - 1)))).wkt
    share = C.lease_valid_share(blocks, lease, 2.4)
    assert share == pytest.approx(1 - 200.0 * 200.0 / (SIDE_M - 2) ** 2, abs=0.01)
    # the thresholds from the pixels: the shift of the scrub, the bars from the stable bare ground (roads and the old pad)
    shift, ho, hn, stable, valid = C.calibrate_lease(blocks, "t", ["20120811"], ["20240908"])
    assert shift == pytest.approx(-0.03, abs=0.01)
    old_bar, new_bar, rank = C.bars(ho, ho, hn)
    assert 175 < old_bar < 190 and 200 < new_bar < 215, (old_bar, new_bar)
    cal = C.Calibration("t", shift, old_bar, new_bar, rank, stable, valid, "20120811", "20240908")
    ruled = C.rule_frame(blocks, cal)
    pieces = [shp_wkb.loads(bytes(r.geom_wkb)) for r in C.pieces_frame(ruled).collect()]
    assert pieces
    # the product's part, with shapely: dissolve, open by 6 m, keep from half an acre
    parts = unary_union(pieces)
    opened = parts.buffer(-C.OPEN_M).buffer(C.OPEN_M)
    kept = [g for g in getattr(opened, "geoms", [opened]) if g.area >= C.MIN_ACRES * C.ACRE_M2]
    assert len(kept) == 1, [(round(g.area), g.centroid.wkt) for g in kept]
    pad = kept[0]
    assert pad.area == pytest.approx(10_000.0, rel=0.08)  # 100 m square, to the 2.4 m block
    assert pad.centroid.distance(box(*NEW_PAD).centroid) < 3.0
    assert not pad.intersects(box(*OLD_PAD)) and not pad.intersects(box(*GAP))  # no older pixel: nothing decided
    # the NDVI drop COG: positive over the new pad (shrubs then, none now), near 0 over the old one
    paths = C.write_block_tiles(ruled, "drop", str(tmp_path / "drop_tiles"), "drop")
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
    s = C.spot_check(pad.wkt, [new_p], [old_p], 0.6, cal)
    assert C.spot_verdict(s, mean_in(NEW_PAD), cal) == []
    assert s["flagged_share"] > 0.9 and s["bright_new"] > 215 and s["bright_old"] < 140


@needs_osgeo
def test_the_geobrix_picture_is_rgb_with_black_as_nodata_over_two_pixel_sizes(spark, tmp_path):
    import raster as R

    # a 0.6 m file and a 0.3 m file side by side; the 0.6 m one has a black corner over the 0.3 m one's ground
    a6 = np.zeros((4, 400, 400), "uint8")
    a6[0], a6[1], a6[2], a6[3] = 120, 130, 140, 250
    a6[:, :100, 300:] = 0  # black corner
    f6 = _write(tmp_path / "m_a_20240908.tif", a6, from_origin(X0, Y0, 0.6, 0.6))
    a3 = np.zeros((4, 800, 400), "uint8")
    a3[0], a3[1], a3[2], a3[3] = 200, 190, 180, 250
    f3 = _write(tmp_path / "m_b_20240502.tif", a3, from_origin(X0 + 180.0, Y0, 0.3, 0.3))
    from rasterio.warp import transform_bounds

    bbox = transform_bounds(UTM, "EPSG:4326", X0 + 1, Y0 - 239, X0 + 299, Y0 - 1)
    four = R.naip_picture(spark, [f6, f3], bbox, str(tmp_path / "cogs"), "four", str(tmp_path / "scratch"), str(tmp_path / "work4"), res=0.6, chunk=128, bands=(1, 2, 3, 4))
    with rasterio.open(four) as d:
        assert d.count == 4 and d.read(4)[d.index(X0 + 60, Y0 - 120)] == 250  # the mosaic of the change act keeps the near-infrared
    out = R.naip_picture(spark, [f6, f3], bbox, str(tmp_path / "cogs"), "pic", str(tmp_path / "scratch"), str(tmp_path / "work"), res=0.6, chunk=128)
    with rasterio.open(out) as d:
        assert d.count == 3 and d.nodata == 0 and d.res == pytest.approx((0.6, 0.6))
        pic = d.read()

        def at(x, y):
            r, c = d.index(x, y)
            return pic[:, r, c].tolist()

    assert at(X0 + 60, Y0 - 120) == [120, 130, 140]  # the 0.6 m flight, the NIR band left out
    assert at(X0 + 200, Y0 - 30) == [200, 190, 180]  # the 0.3 m ground shows through the 0.6 m file's black corner
    assert at(X0 + 200, Y0 - 150) in ([120, 130, 140], [200, 190, 180])  # both flights there: either is the same ground
    assert (pic.max(axis=0) > 0).mean() > 0.95  # no seam of NoData between the chunks


def test_a_chunk_of_a_coarse_picture_is_sized_to_the_overview_it_reads():
    import raster as R

    assert R.overview_chunk(1024, 0.6, 38.0, [2, 4, 8, 16, 32]) == 517  # read at 19.2 m: 1024 of those pixels a chunk
    assert R.overview_chunk(1024, 0.3, 38.0, [2, 4, 8, 16, 32]) == 258  # the 0.3 m files' 1/32 is 9.6 m
    assert R.overview_chunk(1024, 0.6, 38.0, []) == 16  # no overview: native pixels, the smallest chunk


@needs_osgeo
def test_a_coarse_overlay_reads_an_existing_mosaic_through_its_overview_and_keeps_its_four_bands(spark, tmp_path):
    """The slope overlay's coarse picture: chunks of a minted 4-band VRT of small COGs with only a 1/2 overview, read at that
    overview (`gbx_rst_fromfile` with a resolution) and resampled to 8 m, all 4 bands (the alpha) kept."""
    import raster as R
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from rasterio.enums import Resampling
    from rasterio.warp import transform_bounds

    tiles = []
    for k in range(2):
        a = np.zeros((4, 256, 256), "uint8")
        a[0], a[1], a[2], a[3] = 255, 138, 115, 255  # coral, opaque
        f = _write(tmp_path / f"slope_overlay_1m_r00000_c{k:05d}.tif", a, from_origin(X0 + k * 256.0, Y0, 1.0, 1.0))
        with rasterio.open(f, "r+") as d:
            d.build_overviews([2], Resampling.nearest)
        tiles.append(f)
    vrt = mint_vrt(tiles, out=str(tmp_path / "slope_overlay_1m.vrt"))
    with rasterio.open(vrt) as d:
        assert d.overviews(1) == [2] and d.count == 4
    bbox = transform_bounds(UTM, "EPSG:4326", X0 + 10, Y0 - 246, X0 + 502, Y0 - 10)
    out = R.naip_picture(spark, [], bbox, str(tmp_path / "cogs"), "slope_overlay_8m", str(tmp_path / "s"), str(tmp_path / "w"), res=8.0,
                         chunk=32, make=lambda w: w, overviews=True, mosaic=vrt)  # fmt: skip
    with rasterio.open(out) as d:
        assert d.res == pytest.approx((8.0, 8.0)) and d.count == 4
        px = d.read()[:, d.height // 2, d.width // 2].tolist()
    assert px == [255, 138, 115, 255]


@needs_osgeo
def test_a_coarse_picture_reads_its_chunks_from_the_overviews(spark, tmp_path):
    import raster as R
    from rasterio.enums import Resampling
    from rasterio.warp import transform_bounds

    # each 16-pixel run of a row is 8 pixels of 200 then 8 of 50: a nearest overview at 1/16 is one of them everywhere, an
    # average of the native pixels is 125, so the picture's value says which pixels the chunk read
    a = np.full((4, 1024, 1024), 250, "uint8")
    a[:3] = np.where((np.arange(1024) % 16) < 8, 200, 50).astype("uint8")[None, None, :]
    f = _write(tmp_path / "m_c_20240908.tif", a, from_origin(X0, Y0, 0.6, 0.6))
    with rasterio.open(f, "r+") as d:
        d.build_overviews([2, 4, 8, 16], Resampling.nearest)
    bbox = transform_bounds(UTM, "EPSG:4326", X0 + 20, Y0 - 590, X0 + 590, Y0 - 20)
    out = R.naip_picture(spark, [f], bbox, str(tmp_path / "cogs"), "coarse", str(tmp_path / "s"), str(tmp_path / "w"), res=12.0, chunk=64, overviews=True)
    with rasterio.open(out) as d:
        # read at the 1/16 overview (9.6 m), the coarsest no coarser than 12 m, then made the 12 m asked for: a picture at the
        # overview's own pixel is finer than its name says, and a reader of it at 12 m then decodes it whole
        assert d.res == pytest.approx((12.0, 12.0)) and d.count == 3
        pic = d.read(1, masked=True)
    vals = set(np.unique(pic.compressed()).tolist())
    assert vals and vals <= {200, 50}, vals  # from the overview, not 125 from the native pixels


def test_a_picture_with_a_chunk_missing_fails():
    import raster as R

    rows = [("pic_g0_r000000_c000000", "v", "w", 0.6), ("pic_g0_r000000_c001024", "v", "w", 0.6)]
    R.check_chunks(rows, ["/x/chunks/pic_g0_r000000_c000000.tif", "/x/chunks/pic_g0_r000000_c001024.tif"])
    with pytest.raises(RuntimeError, match="1 of 2 picture chunks were not written"):
        R.check_chunks(rows, ["/x/chunks/pic_g0_r000000_c000000.tif"])


def test_the_change_task_imports_and_names_its_steps():
    import importlib.util
    from pathlib import Path

    path = Path(__file__).resolve().parent.parent / "tiles" / "change_task.py"
    spec = importlib.util.spec_from_file_location("change_task_under_test", path)
    task = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(task)
    assert task.STEPS == ("derive", "polygons", "tiles", "publish", "check")
    # the sensitivity passes are off unless a calibration run asks for them
    assert C.SENSITIVITY == C.NDVI_BARE_SENSITIVITY == C.RANK_TOL_SENSITIVITY == ()
    assert task.parse_args([]).sensitivity == "false"
    task.set_sensitivity(True)
    try:
        assert task.C.SENSITIVITY == (0.70, 0.80) and task.C.NDVI_BARE_SENSITIVITY == (0.02, 0.04)
    finally:
        task.set_sensitivity(False)
    assert task.C.SENSITIVITY == () and task.C.RANK_TOL_SENSITIVITY == ()
    assert "gbx_rst_histogram" in task.GBX_FUNCTIONS and "gbx_calls" in task.CALIBRATION_COLUMNS


def test_the_change_polygons_comments_define_a_patch_and_a_pad():
    import importlib.util
    from pathlib import Path

    spec = importlib.util.spec_from_file_location("change_task_comments", Path(__file__).resolve().parent.parent / "tiles" / "change_task.py")
    task = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(task)
    assert "a patch: every row is a patch of new ground" in task.POLYGONS_COMMENT and "from the centroid of the patch, in metres on EPSG:5070" in task.POLYGONS_COMMENT
    assert "A patch is any new ground (every row), a pad only a patch with is_pad" in task.POLYGONS_COLUMNS["is_pad"]
    assert set(task.POLYGONS_COLUMNS) >= {"id", "acres", "is_pad", "has_well_100m", "nearest_well_m", "nearest_pipeline_m"}
    # "no well on it yet" is has_well_100m = false, said in the table's comment and in the column's
    assert "every row is a patch of new ground" in task.POLYGONS_COMMENT and "has_well_100m = false" in task.POLYGONS_COMMENT
    assert "has_well_100m = false" in task.POLYGONS_COLUMNS["has_well_100m"]
    # the distance to a pipeline is a column: from the centroid, EPSG:5070, never NULL, ranked on directly
    col = task.POLYGONS_COLUMNS["nearest_pipeline_m"]
    assert "centroid of the patch" in col and "EPSG:5070" in col and "never NULL" in col and "ORDER BY nearest_pipeline_m" in col
    assert "do not measure at query time" in task.POLYGONS_COMMENT


def test_the_nearest_pipeline_is_the_exact_minimum_from_the_centroid_in_5070_made_from_the_stage_table():
    sql = C.pipeline_distance_sql("c.s.stage", "c.s.silver_pipelines")
    assert "st_transform(st_centroid(geometry), 5070) AS c FROM c.s.stage" in sql  # the centroid in lon/lat, as the Genie instructions state it
    assert "st_transform(geom, 5070) AS g FROM c.s.silver_pipelines" in sql
    assert "min(st_distance(p.c, l.g))" in sql and "CROSS JOIN" in sql and "GROUP BY p.id" in sql  # every line: exact, not the nearest one a prefilter found
    assert "AS nearest_pipeline_m" in sql and "round(" in sql
    # the polygons statement is the one it was: the dissolve is read once more by the well distance only, never again for the pipelines
    assert "nearest_pipeline_m" not in C.polygons_sql("p", "w", "o", {"pad_window": (2012, 2024)})
    assert "nearest pipeline: min(st_distance(st_transform(st_centroid(geometry), 5070)" in C.PRODUCT_CALL


def test_the_pipeline_recount_checks_the_distance_by_dwithin_both_ways():
    sql = C.pipeline_recount_sql("c.s.change_polygons", "c.s.silver_pipelines")
    assert "st_dwithin(p.c, l.g, p.d + 1)" in sql and "st_dwithin(p.c, l.g, p.d - 1)" in sql and "st_centroid(geometry)" in sql
    assert "min(" not in sql  # a different form than the column's own minimum
    assert C.pipeline_recount_verdict({"patches": 1554, "missing": 0, "unreached": 0, "closer": 0}) == []
    bad = C.pipeline_recount_verdict({"patches": 1554, "missing": 2, "unreached": 3, "closer": 4})
    assert len(bad) == 3 and "2 of 1554 patches has no nearest_pipeline_m" in bad[0] and "nearer" in bad[2]
    assert C.pipeline_recount_verdict({"patches": 0, "missing": 0, "unreached": 0, "closer": 0})


def test_the_bare_test_and_the_tolerance_are_parameters_of_the_rule():
    cal = CAL._replace(ndvi_bare=0.04)
    calc = json.loads(C.changed_expr(cal))["calc"]
    assert "(B < 0.04)" in calc and "< 0.04)" in calc.split("(1 - ")[1]
    assert json.loads(C.bare_expr(-0.03, 0.02))["calc"] == "(A < 0.02) * ((B - (-0.03)) < 0.02)"
    assert C.changed_oracle(np.array([215.0]), np.array([0.035]), np.array([150.0]), np.array([0.2]), cal)[0]
    assert not C.changed_oracle(np.array([215.0]), np.array([0.035]), np.array([150.0]), np.array([0.2]), CAL)[0]
    rng = np.random.default_rng(8)
    hists = {"pad_window": (_hist(rng, 180), _hist(rng, 200)), "escarpment": (_hist(rng, 172), _hist(rng, 130))}
    flights = {"pad_window": ["20120811"], "escarpment": ["20120811"]}
    _, tight = C.older_bars(hists, flights, tol=0.05)
    _, loose = C.older_bars(hists, flights, tol=0.30)
    assert "own" in tight["escarpment"] and loose["escarpment"].startswith("shared")
    on = C.SENSITIVITY_ON
    assert on["NDVI_BARE_SENSITIVITY"] == (0.02, 0.04) and on["RANK_TOL_SENSITIVITY"] == (0.05, 0.15) and on["SENSITIVITY"] == (0.70, 0.80)


def _pixels(tile):
    """The pixels of a block tile (its GTiff bytes) as a flat list."""
    from rasterio.io import MemoryFile

    with MemoryFile(bytes(tile["raster"])) as mf, mf.open() as d:
        return d.read(1, masked=True).filled(np.nan).ravel().tolist()
