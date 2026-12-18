"""truths.py: the numpy kernels on synthetic arrays, and the whole computation on tiny synthetic COGs whose answers
are known by construction."""

import datetime
import json
import math
import sys
from pathlib import Path

import numpy as np
import pytest

_HERE = Path(__file__).resolve()
sys.path.insert(0, str(_HERE.parents[2] / "genie"))
import agent_spec as spec  # noqa: E402
import run_questions as rq  # noqa: E402
import truths as tr  # noqa: E402

rasterio = pytest.importorskip("rasterio")
shapely = pytest.importorskip("shapely")
from rasterio.enums import Resampling  # noqa: E402
from rasterio.transform import from_origin  # noqa: E402
from shapely.geometry import box  # noqa: E402

# -- kernels ---------------------------------------------------------------------------------------------------------


def test_the_versions_and_defaults_match_the_runner_and_the_agent():
    assert tr.GATE_VERSION == rq.GATE_VERSION == 3
    assert (tr.DEFAULT_CATALOG, tr.DEFAULT_SCHEMA) == (spec.CATALOG, spec.DATA_SCHEMA)
    # the fire's windows, the ring and the classes are the ones the agent is taught and the notebook runs
    sql = spec.spec().SQL_SEVERITY
    for date in (*tr.PRE_WINDOW, *tr.POST_WINDOW):
        assert date in sql
    assert "5000" in sql and "1000" in sql and "80.0" in sql and "1000" in sql
    for limit in tr.CLASS_LIMITS:
        assert str(limit) in sql
    assert (
        tr.FIRE_ID in sql
        and tr.PERMIAN_ID in spec.EXAMPLES[7][1]
        and tr.CROPLAND_COUNTY in spec.EXAMPLES[6][1]
    )
    assert f"== {tr.CROPLAND_CLASS}" in spec.EXAMPLES[6][1]
    assert (
        f"A >= {tr.BARE_NDVI}" in spec.EXAMPLES[7][1]
        and f"LIMIT {tr.WELL_CANDIDATES}" in spec.EXAMPLES[7][1]
    )


def test_pick_level_takes_the_coarsest_overview_at_least_as_fine_as_asked():
    assert tr.pick_level(10.0, [2, 4, 8, 16], 80.0) == 3  # 80 m is the 8x overview
    assert tr.pick_level(10.0, [2, 4, 8, 16], 79.0) == 2
    assert tr.pick_level(10.0, [2, 4, 8, 16], 5.0) == 0
    assert tr.pick_level(10.0, [2, 4, 8, 16], None) == 0
    assert tr.pick_level(10.0, [2, 4, 8, 16], 1000.0) == 4
    assert (
        tr.pick_level(0.0001, [2, 4, 8], 0.0007) == 2
    )  # 0.0008 is too coarse for 0.0007
    assert tr.pick_level(10.0, [], 80.0) == 0


def test_normalized_difference_skips_nodata_zero_and_nan():
    nir = np.array([3000, 0, 3000, 1000, np.nan])
    red = np.array([1000, 1000, 0, -1000, 1000])
    got = tr.normalized_difference(nir, red)
    assert got[0] == pytest.approx(0.5)
    assert (
        np.isnan(got[1]) and np.isnan(got[2]) and np.isnan(got[3]) and np.isnan(got[4])
    )  # nodata, zero sum, nan


def test_classes_follow_the_usgs_limits_and_acres_use_the_pixel_area():
    d = np.array([[-0.5, 0.0999, 0.1], [0.2699, 0.27, 0.4399], [0.44, 0.6599, np.nan]])
    assert tr.classify_dnbr(d).tolist() == [[1, 1, 2], [2, 3, 3], [4, 4, 0]]
    d = np.array([0.0] * 10 + [0.2] * 6 + [0.3] * 3 + [0.5] * 2 + [0.7] + [np.nan] * 4)
    s = tr.burn_summary(d, 6400.0)
    acre = 6400.0 / 4046.8564224
    assert s["pixels"] == {
        "Unburned": 10,
        "Low": 6,
        "Moderate-low": 3,
        "Moderate-high": 2,
        "High": 1,
    }
    assert s["acres"]["Low"] == pytest.approx(6 * acre)
    assert s["low_or_worse"] == pytest.approx(12 * acre) and s[
        "moderate_low_or_worse"
    ] == pytest.approx(6 * acre)
    assert s["data_acres"] == pytest.approx(22 * acre)  # the NaN pixels hold no data
    assert s["mean_dnbr"] == pytest.approx(np.nanmean(d))


def test_overlap_mean_averages_where_tiles_overlap_and_keeps_the_rest():
    a = np.array([[0.2, 0.2, np.nan], [0.2, 0.2, np.nan]])
    b = np.array([[np.nan, 0.6, 0.6], [np.nan, 0.6, 0.6]])
    got = tr.overlap_mean([a, b])
    assert got.tolist() == [
        [0.2, pytest.approx(0.4), 0.6],
        [0.2, pytest.approx(0.4), 0.6],
    ]
    assert np.isnan(tr.overlap_mean([np.full((1, 2), np.nan)] * 2)).all()


def test_the_mosaic_puts_tiles_on_the_first_grid_and_means_the_overlap():
    ga = tr.Grid(0.0, 100.0, 10.0, 10.0, 4, 4)  # x 0..40, y 60..100
    gb = tr.Grid(
        20.0, 100.0, 10.0, 10.0, 4, 4
    )  # x 20..60: overlaps columns 2 and 3 of a
    gc = tr.Grid(-10.0, 70.0, 10.0, 10.0, 2, 2)  # sticks out left and below
    a, b, c = np.full((4, 4), 0.2), np.full((4, 4), 0.6), np.full((2, 2), 0.1)
    m, g = tr.mosaic_mean([(a, ga), (b, gb), (c, gc)])
    assert g.x0 == -10.0 and g.y0 == 100.0 and (g.rx, g.ry) == (10.0, 10.0)
    assert g.bounds == (-10.0, 50.0, 60.0, 100.0) and (g.h, g.w) == (5, 7)
    row0 = m[0].tolist()
    assert (
        np.isnan(row0[0])
        and row0[1] == pytest.approx(0.2)
        and row0[3] == pytest.approx(0.4)
        and row0[5] == pytest.approx(0.6)
    )
    assert m[3, 0] == pytest.approx(0.1) and m[3, 1] == pytest.approx(
        0.15
    )  # c (0.1) and a (0.2) meet at x 0..10


def test_resample_and_sampling_are_nearest_and_nan_outside():
    g = tr.Grid(0.0, 40.0, 10.0, 10.0, 4, 4)
    z = np.arange(16, dtype=float).reshape(4, 4)
    pts = tr.sample_nearest(
        z, g, np.array([5.0, 35.0, 45.0, 5.0]), np.array([35.0, 5.0, 5.0, 45.0])
    )
    assert pts[:2].tolist() == [0.0, 15.0] and np.isnan(pts[2:]).all()
    half = tr.Grid(5.0, 40.0, 10.0, 10.0, 4, 4)  # shifted half a pixel
    out = tr.resample_nearest(z, g, half)
    # the centres of `half` are x = 10, 20, 30, 40: source columns 1, 2, 3 and (40 is the edge) none
    assert out[0, :3].tolist() == [1.0, 2.0, 3.0] and np.isnan(out[:, 3]).all()
    assert tr.resample_nearest(z, g, g).tolist() == z.tolist()


def test_polygon_mask_uses_the_pixel_centre():
    g = tr.Grid(0.0, 40.0, 10.0, 10.0, 4, 4)
    m = tr.polygon_mask(box(0, 20, 20, 40), g)  # the upper-left 2 x 2 pixels
    assert m.sum() == 4 and m[:2, :2].all()
    assert tr.polygon_mask(box(0, 0, 2, 2), g).sum() == 0  # no centre inside


def test_cropland_means_and_seasons():
    ndvi = np.array([[0.2, 0.4, np.nan], [0.6, 0.8, 0.1]])
    crop = np.array([[True, True, True], [False, True, False]])
    mean, n = tr.cropland_scene_mean(ndvi, crop)
    assert n == 3 and mean == pytest.approx((0.2 + 0.4 + 0.8) / 3)
    assert tr.cropland_scene_mean(ndvi, np.zeros_like(crop)) == (None, 0)
    s = tr.season_means([(2023, 0.30), (2023, 0.40), (2023, None), (2024, 0.5)])
    assert s[2023] == {
        "scenes": 3,
        "scenes_with_cropland": 2,
        "mean": pytest.approx(0.35),
    }
    assert s[2024]["mean"] == 0.5


def test_horn_slope_of_a_plane_and_a_flat_surface():
    x = np.arange(8) * 10.0
    plane = np.tile(0.5 * x, (6, 1))  # rises 0.5 m per metre eastwards
    s = tr.horn_slope(plane, 10.0, 10.0)
    assert np.isnan(s[0]).all() and np.isnan(s[:, 0]).all() and np.isnan(s[-1]).all()
    assert s[1:-1, 1:-1] == pytest.approx(math.degrees(math.atan(0.5)))
    north = np.tile(
        (0.2 * np.arange(6) * 10.0)[:, None], (1, 8)
    )  # rises 0.2 m per metre southwards
    assert tr.horn_slope(north, 10.0, 10.0)[2, 2] == pytest.approx(
        math.degrees(math.atan(0.2))
    )
    assert np.nanmax(tr.horn_slope(np.full((5, 5), 100.0), 10.0, 10.0)) == 0.0
    holed = plane.copy()
    holed[2, 3] = np.nan
    around = tr.horn_slope(holed, 10.0, 10.0)[
        1:4, 2:5
    ]  # the eight cells around the hole see it; the hole's own does not
    assert np.isnan(around).sum() == 8 and np.isfinite(around[1, 1])
    assert np.isnan(tr.horn_slope(np.zeros((2, 5)), 10.0, 10.0)).all()


def test_well_stats_are_means_over_the_buffer_pixels_and_none_without_any():
    flag = np.array([[1.0, 0.0, 1.0], [np.nan, 1.0, 0.0]])
    fmask = np.array([[True, True, True], [True, True, False]])
    slope = np.array([[5.0, 15.0, 10.0], [20.0, np.nan, 1.0]])
    smask = np.array([[True, True, False], [True, True, False]])
    # flag pixels kept: 1, 0, 1, (nan skipped), 1 -> 3 of 4; slope kept: 5, 15, 20 -> 13.3
    assert tr.well_stats(flag, fmask, slope, smask) == (75.0, 13.3)
    nothing = np.zeros_like(fmask)
    assert tr.well_stats(flag, nothing, slope, smask) == (None, 13.3)
    assert tr.well_stats(flag, fmask, slope, nothing) == (75.0, None)


def test_rank_wells_orders_by_share_then_slope_then_api_and_drops_unflagged():
    rows = [
        {"api": "c", "new_bare_pct": 20.0, "mean_slope_deg": 3.0, "steep": False},
        {"api": "a", "new_bare_pct": 20.0, "mean_slope_deg": 12.0, "steep": True},
        {"api": "z", "new_bare_pct": 0.0, "mean_slope_deg": 30.0, "steep": True},
        {"api": "b", "new_bare_pct": 20.0, "mean_slope_deg": 3.0, "steep": False},
        {"api": "d", "new_bare_pct": 60.0, "mean_slope_deg": 1.0, "steep": False},
    ]
    assert [r["api"] for r in tr.rank_wells(rows)] == ["d", "a", "b", "c"]


def test_a_log_block_is_extracted_and_dumps_are_sorted():
    text = tr.dumps({"b": 1, "a": {"y": np.float64(2.5), "x": np.int64(3)}})
    assert text.index('"a"') < text.index('"b"') and text.index('"x"') < text.index(
        '"y"'
    )
    log = f"noise\n{tr.BEGIN}\n{text}\n{tr.END}\nmore noise"
    assert tr.extract(log) == {"a": {"x": 3, "y": 2.5}, "b": 1}
    with pytest.raises(ValueError, match="Fix:"):
        tr.extract("no block here")


def test_main_extracts_a_run_log_into_the_truths_file(tmp_path):
    log = tmp_path / "run.log"
    log.write_text(f"{tr.BEGIN}\n{tr.dumps({'gate_version': 3})}\n{tr.END}\n")
    out = tmp_path / "truths.json"
    tr.main(["--extract", str(log), "--out", str(out)])
    assert json.loads(out.read_text()) == {"gate_version": 3}


def test_the_truths_file_loads_into_the_gates_unchanged(tmp_path):
    """What `build` writes (its keys) is what `load_truths` reads."""
    q3 = {
        "acres": {n: 1 for n in tr.CLASS_NAMES},
        "low_or_worse": 4,
        "perimeter": 5,
        "people": 6,
    }
    doc = {
        "gate_version": 3,
        "generated": "2000-01-02",
        "q3": q3,
        "q1": {
            "rows": [
                {
                    "product": "s2_l2a",
                    "tier": "enhanced",
                    "best_resolution_m": 10.0,
                    "first_date": "a",
                    "last_date": "b",
                    "assets": 1,
                }
            ]
        },
        "q5n": {
            "mean_dnbr": 0.1,
            "acres_moderate_low_or_worse": 2,
            "acres_low_or_worse": 3,
            "county_acres": 4,
        },
        "q2": {
            "ndvi_2023": 0.3,
            "ndvi_2024": 0.4,
            "change": 0.1,
            "scenes_2023": 1,
            "scenes_2024": 2,
        },
        "q4": {
            "wells": [],
            "candidates": [],
            "dropped_wells": 0,
            "evaluated_wells": 0,
            "flag_rate": None,
        },
    }
    f = tmp_path / "t.json"
    f.write_text(tr.dumps(doc))
    try:
        rq.load_truths(f)
        assert (
            rq.GROUND_TRUTH["people"] == 6
            and rq.TRUTHS_META["generated"] == "2000-01-02"
        )
        assert rq.Q2_TRUTH["change"] == 0.1 and rq.Q4_TRUTH["evaluated_wells"] == 0
    finally:
        rq.clear_truths()


# -- synthetic rasters -----------------------------------------------------------------------------------------------

UTM = "EPSG:32614"
BANDS = ["B02", "B03", "B04", "B08", "B11", "B12", "SCL"]
DAY = datetime.date


def lonlat_box(x0, y0, x1, y1, crs=UTM):
    """A UTM rectangle as a polygon in lon/lat (the corners are projected, the edges stay straight)."""
    t = tr.transformer(crs, "EPSG:4326")
    return shapely.Polygon(
        [t.transform(x, y) for x, y in [(x0, y0), (x1, y0), (x1, y1), (x0, y1)]]
    )


def write_s2(path, x0, y0, size, regions, base):
    """A seven-band 10 m scene of size x size pixels in UTM: B08 and B12 (or B04) from `regions`.

    `regions` is a list of (xmin, ymin, xmax, ymax, {band: value}) in UTM metres painted over `base`, a {band: value}.
    """
    arr = np.zeros((7, size, size), dtype=np.uint16)
    for b, v in base.items():
        arr[BANDS.index(b)] = v
    for xa, ya, xb, yb, vals in regions:
        c0, c1 = int(round((xa - x0) / 10)), int(round((xb - x0) / 10))
        r0, r1 = int(round((y0 - yb) / 10)), int(round((y0 - ya) / 10))
        for b, v in vals.items():
            arr[BANDS.index(b), r0:r1, c0:c1] = v
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=size,
        height=size,
        count=7,
        dtype="uint16",
        crs=UTM,
        transform=from_origin(x0, y0, 10.0, 10.0),
        nodata=0,
        tiled=True,
        blockxsize=128,
        blockysize=128,
    ) as dst:
        dst.write(arr)
        dst.build_overviews([2, 4, 8], Resampling.average)
    return lonlat_box(x0, y0 - size * 10, x0 + size * 10, y0)


def row(
    asset_id,
    product,
    path,
    fp,
    tier="enhanced",
    aoi="smokehouse_creek",
    day=DAY(2024, 2, 1),
    cloud=1.0,
    bands=None,
):
    return {
        "asset_id": asset_id,
        "product": product,
        "tier": tier,
        "aoi_id": aoi,
        "acquired_date": day,
        "bands": bands or BANDS,
        "cloud_pct": cloud,
        "path": str(path),
        "fp": fp,
    }


@pytest.fixture
def rs():
    r = tr.Rasters()
    yield r
    r.close()


# NBR = (B08 - B12) / (B08 + B12): pre 0.5; ring after 0.4; burned after -0.1 (tile A) and -0.3 (tile B).
PRE = {"B08": 3000, "B12": 1000}
POST_RING = {"B08": 1400, "B12": 600}
POST_A = {"B08": 900, "B12": 1100}
POST_B = {"B08": 700, "B12": 1300}
PERIM = (502400, 3897600, 503200, 3898400)  # 10 x 10 pixels at 80 m
BURNED = (502800, 3897600, 503200, 3898400)  # its right half


def burn_fixture(tmp_path):
    ax0, ay0 = 500000.0, 3900000.0
    bx0 = 502800.0
    rows = []
    for tile, x0, post in (("14SAA", ax0, POST_A), ("14SBB", bx0, POST_B)):
        fp = None
        for kind, day, vals, regions in (
            ("pre", DAY(2024, 2, 1), PRE, []),
            ("post", DAY(2024, 3, 10), POST_RING, [(*BURNED, post)]),
        ):
            path = tmp_path / f"{tile}_{kind}.tif"
            fp = write_s2(path, x0, ay0, 640, regions, {**vals, "B04": 1000, "SCL": 4})
            rows.append(row(f"s2_{tile}_{day:%Y%m%d}", "s2_l2a", path, fp, day=day))
    # WorldPop: 1.5 people a pixel on a 0.001 degree grid, nodata -99999 on the right-hand strip
    pop = tmp_path / "pop.tif"
    west, south, east, north = lonlat_box(*PERIM).bounds
    w = int((east - west) / 0.001) + 6
    h = int((north - south) / 0.001) + 6
    data = np.full((1, h, w), 1.5, dtype=np.float32)
    with rasterio.open(
        pop,
        "w",
        driver="GTiff",
        width=w,
        height=h,
        count=1,
        dtype="float32",
        crs="EPSG:4326",
        transform=from_origin(west - 0.003, north + 0.003, 0.001, 0.001),
        nodata=-99999.0,
    ) as dst:
        dst.write(data)
    popfp = box(west - 0.003, south - 0.003, east + 0.003, north + 0.003)
    rows.append(
        row(
            "pop_x",
            "population",
            pop,
            popfp,
            tier="enhanced",
            day=DAY(2020, 1, 1),
            bands=["population"],
        )
    )
    aois = {
        tr.FIRE_ID: {"name": "Fire", "kind": "fire", "poly": lonlat_box(*PERIM)},
        "tx_hutchinson": {
            "name": "Hutchinson",
            "kind": "county",
            "poly": lonlat_box(502800, 3896800, 504000, 3899200),
        },
    }
    return rows, aois


def test_the_burn_is_the_mean_of_overlapping_tiles_with_per_tile_ring_offsets(
    tmp_path, rs, monkeypatch
):
    monkeypatch.setattr(tr, "RING_INNER_M", 200)
    monkeypatch.setattr(tr, "RING_OUTER_M", 600)
    monkeypatch.setattr(tr, "MIN_RING_PX", 10)
    rows, aois = burn_fixture(tmp_path)
    q3, q5n = tr.truth_burn(rs, rows, aois, "2000-01-03")
    acre = 6400.0 / 4046.8564224
    # the left half is tile A alone (dNBR 0.1, offset 0.1 -> 0: unburned); the right half is the mean of A (0.6 -> 0.5)
    # and B (0.8 -> 0.7): 0.6, Moderate-high. Last tile wins would make it High (B) or the same as A.
    assert q3["acres"] == {
        "Unburned": round(50 * acre),
        "Low": 0,
        "Moderate-low": 0,
        "Moderate-high": round(50 * acre),
        "High": 0,
    }
    assert q3["low_or_worse"] == round(50 * acre) and q3[
        "moderate_low_or_worse"
    ] == round(50 * acre)
    assert q3["data_acres"] == round(100 * acre)
    assert q3["tiles"]["14SAA"]["offset"] == pytest.approx(0.1) and q3["tiles"][
        "14SBB"
    ]["offset"] == pytest.approx(0.1)
    assert q3["tiles"]["14SAA"]["ring_px"] >= 10
    # people: 1.5 for each 0.001 degree pixel whose centre is inside the perimeter (about 800 m x 800 m)
    deg2 = 0.001 * 0.001
    area_px = lonlat_box(*PERIM).area / deg2
    assert q3["people_pixels"] == pytest.approx(area_px, rel=0.12) and q3[
        "people"
    ] == pytest.approx(1.5 * q3["people_pixels"], abs=1)
    assert q3["perimeter"] == pytest.approx(800 * 800 / 4046.8564224, rel=0.01)
    assert set(q3["assets"]) == {
        "s2_14SAA_20240201",
        "s2_14SAA_20240310",
        "s2_14SBB_20240201",
        "s2_14SBB_20240310",
        "pop_x",
    }
    assert (
        q3["method"]
        and q3["run_date"] == "2000-01-03"
        and "notebook_01_mean_rule" in q3
    )
    # Hutchinson stand-in: 15 x 30 pixels at 80 m, the burned rectangle (50 pixels at 0.6) inside it
    assert q5n["mean_dnbr"] == pytest.approx(50 * 0.6 / 450, abs=2e-4)
    assert q5n["acres_moderate_low_or_worse"] == round(50 * acre) and q5n[
        "acres_low_or_worse"
    ] == round(50 * acre)
    assert q5n["data_acres"] == round(450 * acre) and q5n["tiles"] == ["14SAA", "14SBB"]


def test_a_tile_without_enough_ring_pixels_gets_no_offset(tmp_path, rs, monkeypatch):
    monkeypatch.setattr(tr, "RING_INNER_M", 200)
    monkeypatch.setattr(tr, "RING_OUTER_M", 600)
    monkeypatch.setattr(tr, "MIN_RING_PX", 10**6)
    rows, aois = burn_fixture(tmp_path)
    q3, _ = tr.truth_burn(rs, rows, aois, "2000-01-03")
    assert q3["tiles"]["14SAA"]["offset"] == 0.0
    assert (
        q3["acres"]["High"] > 0
    )  # without the 0.1 offset the overlap mean of 0.6 and 0.8 is 0.7: High


def test_two_scenes_of_one_tile_in_a_window_are_refused(tmp_path):
    rows, aois = burn_fixture(tmp_path)
    twin = {
        **rows[0],
        "asset_id": "s2_14SAA_20240205",
        "acquired_date": DAY(2024, 2, 5),
    }
    with pytest.raises(ValueError, match="one of each is expected"):
        tr.burn_pairs([*rows, twin], aois[tr.FIRE_ID]["poly"])


def lc_raster(
    path,
    x0,
    y0,
    size,
    crs,
    res,
    cropland_from_x=None,
    all_class=None,
    overviews=(2, 4),
    resampling=Resampling.nearest,
):
    """WorldCover-like uint8: class 10, with 40 from `cropland_from_x` eastwards (or one class everywhere)."""
    arr = np.full(
        (1, size, size), 10 if all_class is None else all_class, dtype=np.uint8
    )
    if cropland_from_x is not None:
        arr[:, :, int(round((cropland_from_x - x0) / res)) :] = 40
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=size,
        height=size,
        count=1,
        dtype="uint8",
        crs=crs,
        transform=from_origin(x0, y0, res, res),
        nodata=0,
    ) as dst:
        dst.write(arr)
        dst.build_overviews(list(overviews), resampling)


def q2_fixture(tmp_path, lc_crs=UTM, lc_from=503200.0, lc_kw=None, strip=False):
    x0, y0 = 500000.0, 3700000.0
    county = lonlat_box(x0, y0 - 6400, x0 + 6400, y0)
    rows = []
    # left half low NDVI, right half (x >= 503200, the cropland) high; values: ndvi = (B08 - B04) / (B08 + B04)
    plan = [
        ("s2_14SCC_20230610", DAY(2023, 6, 10), 0.1, 0.5, 3000, 1000, 1500, 500),
        ("s2_14SCC_20230715", DAY(2023, 7, 15), 0.1, 0.3, 2600, 1400, 1500, 500),
        ("s2_14SCC_20240612", DAY(2024, 6, 12), 0.1, 0.6, 4000, 1000, 1500, 500),
        (
            "s2_14SCC_20241005",
            DAY(2024, 10, 5),
            0.1,
            0.9,
            9000,
            500,
            1500,
            500,
        ),  # October: outside the season
        (
            "s2_14SCC_20230420",
            DAY(2023, 4, 20),
            0.1,
            0.9,
            9000,
            500,
            1500,
            500,
        ),  # April
    ]
    for aid, day, _, _, nir, red, nir_l, red_l in plan:
        path = tmp_path / f"{aid}.tif"
        fp = write_s2(
            path,
            x0,
            y0,
            640,
            [(x0, y0 - 6400, 503200, y0, {"B08": nir_l, "B04": red_l})]
            + (
                [(503200, y0 - 6400, 503280, y0, {"B08": 5000, "B04": 1000})]
                if strip
                else []
            ),
            {"B08": nir, "B04": red, "B12": 800, "SCL": 4},
        )
        rows.append(row(aid, "s2_l2a", path, fp, day=day, aoi="high_plains"))
    lcp = tmp_path / "lc.tif"
    if lc_crs == UTM:
        lc_raster(lcp, x0, y0, 640, UTM, 10.0, cropland_from_x=lc_from, **(lc_kw or {}))
        lcfp = lonlat_box(x0, y0 - 6400, x0 + 6400, y0)
    else:
        raise AssertionError
    rows.append(
        row(
            "wc_x",
            "land_cover",
            lcp,
            lcfp,
            tier="standard",
            aoi="tx",
            day=DAY(2021, 1, 1),
            bands=["map"],
        )
    )
    return rows, {"tx_lubbock": {"name": "Lubbock", "kind": "county", "poly": county}}


def test_cropland_ndvi_is_the_mean_over_class_40_pixels_of_each_scene_and_season(
    tmp_path, rs
):
    rows, aois = q2_fixture(tmp_path)
    q2 = tr.truth_q2(rs, rows, aois, "2000-01-04")
    # the cropland is the right half, where NDVI is (3000-1000)/4000 = 0.5, (2600-1400)/4000 = 0.3 and 0.6
    # (the stand-alone value of the left half is 0.1 here and must not enter); October and April are out
    assert q2["ndvi_2023"] == pytest.approx(0.4, abs=1e-6) and q2[
        "ndvi_2024"
    ] == pytest.approx(0.6, abs=1e-6)
    assert q2["change"] == pytest.approx(0.2, abs=1e-6)
    assert (q2["scenes_2023"], q2["scenes_2024"]) == (2, 1)
    assert "s2_14SCC_20241005" not in q2["assets"] and "wc_x" in q2["assets"]
    assert q2["method"] and q2["run_date"] == "2000-01-04"
    # land cover is read at the full resolution here (a 0.0008 request on a metre grid), so the cross-check agrees
    assert q2["native_land_cover"]["ndvi_2023"] == pytest.approx(0.4, abs=1e-6)
    assert all(m["cropland_pixels"] > 0 for m in q2["scene_means"])


def test_q2_gates_on_the_land_cover_overview_the_agent_reads_not_the_native_one(
    tmp_path, rs, monkeypatch
):
    """prepare_cogs builds overviews with AVERAGE: a block that mixes class 10 and 40 reads as 25, not cropland."""
    # the cropland starts at x = 503240, mid-block of the 8x overview; one 80 m pixel column (503200..503280) is
    # cropland at 10 m but a mixed (class 25) block at 80 m; its NDVI (0.667) differs from the field's
    monkeypatch.setattr(
        tr, "LC_RES_DEG", 80.0
    )  # the metre grid's stand-in for the 0.0008 degree request
    rows, aois = q2_fixture(
        tmp_path,
        lc_from=503240.0,
        strip=True,
        lc_kw={"overviews": (2, 4, 8), "resampling": Resampling.average},
    )
    q2 = tr.truth_q2(rs, rows, aois, "2000-01-04")
    assert q2["ndvi_2023"] == pytest.approx(
        0.4, abs=1e-6
    )  # the overview: the strip is not cropland
    assert q2["ndvi_2024"] == pytest.approx(0.6, abs=1e-6)
    nat = q2["native_land_cover"]
    assert (
        nat["ndvi_2023"] > 0.4 + 0.001 and nat["ndvi_2024"] > 0.6 + 0.001
    )  # full resolution counts the strip
    assert "AVERAGE" not in q2["method"] and "average-resampled" in q2["method"]
    assert "not gated" in nat["note"]


def test_a_county_without_cropland_has_no_season_mean(tmp_path, rs):
    rows, aois = q2_fixture(tmp_path)
    lc = next(r for r in rows if r["product"] == "land_cover")
    lc_raster(Path(lc["path"]), 500000.0, 3700000.0, 640, UTM, 10.0, all_class=10)
    with pytest.raises(ValueError, match="no cropland pixel"):
        tr.truth_q2(rs, rows, aois, "2000-01-04")
    with pytest.raises(ValueError, match="Fix: run notebook 03"):
        tr.truth_q2(
            rs, [r for r in rows if r["product"] != "land_cover"], aois, "2000-01-04"
        )


def test_the_cropland_mask_follows_the_land_cover_into_another_crs(tmp_path, rs):
    x0, y0 = 500000.0, 3700000.0
    grid = tr.Grid(x0, y0, 80.0, 80.0, 20, 20)
    t = tr.transformer(UTM, "EPSG:4326")
    west, south = t.transform(x0 - 500, y0 - 2200)
    east, north = t.transform(x0 + 2100, y0 + 500)
    path = tmp_path / "lc4326.tif"
    n = 400
    res = (east - west) / n
    arr = np.full((1, n, n), 40, dtype=np.uint8)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=n,
        height=n,
        count=1,
        dtype="uint8",
        crs="EPSG:4326",
        transform=from_origin(west, north, res, (north - south) / n),
        nodata=0,
    ) as dst:
        dst.write(arr)
    rows = [
        row(
            "wc4326",
            "land_cover",
            path,
            box(west, south, east, north),
            tier="standard",
            bands=["map"],
        )
    ]
    mask = tr.cropland_mask(rs, rows, grid, rasterio.crs.CRS.from_string(UTM), None)
    assert mask.shape == (20, 20) and mask.all()
    # a point set outside the land cover is not cropland
    far = tr.Grid(x0 + 50000, y0, 80.0, 80.0, 4, 4)
    assert not tr.cropland_mask(
        rs, rows, far, rasterio.crs.CRS.from_string(UTM), None
    ).any()


def dem_raster(path, west, north, n, res, lon_mid, slope):
    """A 4326 elevation raster: rising `slope` (metres per metre) eastwards west of `lon_mid`, flat east of it."""
    lat = north - n * res / 2
    cols = west + (np.arange(n) + 0.5) * res
    z_row = np.where(
        cols < lon_mid,
        slope * (cols - west) * tr.M_PER_DEG * math.cos(math.radians(lat)),
        slope * (lon_mid - west) * tr.M_PER_DEG * math.cos(math.radians(lat)),
    )
    arr = np.tile(z_row.astype(np.float32), (n, 1))[None]
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=n,
        height=n,
        count=1,
        dtype="float32",
        crs="EPSG:4326",
        transform=from_origin(west, north, res, res),
        nodata=-9999.0,
    ) as dst:
        dst.write(arr)
        dst.build_overviews([2, 4, 8], Resampling.average)


def q4_fixture(tmp_path):
    x0, y0 = 500000.0, 3600000.0
    t = tr.transformer(UTM, "EPSG:4326")
    flag_rect = (500800, 3597200, 504000, 3598800)
    base = {"B04": 1000, "B08": 3000, "B12": 800, "SCL": 4}  # NDVI 0.5
    rows = []
    # 2023: the rectangle is green (0.6); 2024: bare (0.05). A cloudier 2023 scene of the tile must not be picked.
    for aid, day, cloud, nir, region in (
        ("s2_14SDD_20230615", DAY(2023, 6, 15), 2.0, 4000, True),
        (
            "s2_14SDD_20230625",
            DAY(2023, 6, 25),
            40.0,
            1050,
            True,
        ),  # cloudy: bare everywhere, would flag every well
        ("s2_14SDD_20240620", DAY(2024, 6, 20), 3.0, 1100, True),
    ):
        path = tmp_path / f"{aid}.tif"
        if cloud == 40.0:
            fp = write_s2(path, x0, y0, 640, [], {**base, "B08": 1050})
        else:
            fp = write_s2(path, x0, y0, 640, [(*flag_rect, {"B08": nir})], base)
        rows.append(row(aid, "s2_l2a", path, fp, aoi="permian", day=day, cloud=cloud))
    ax, ay = t.transform(501000, 3598000)
    bx, by = t.transform(503500, 3598000)
    cx, cy = t.transform(505500, 3594500)
    lon_mid = (ax + bx) / 2
    west, south = t.transform(x0 - 2000, y0 - 8400)
    east, north = t.transform(x0 + 8400, y0 + 2000)
    n = 500
    res = max((east - west) / n, (north - south) / n)
    dpath = tmp_path / "dem.tif"
    dem_raster(dpath, west, north, n, res, lon_mid, slope=0.3)
    dfp = box(west, north - n * res, west + n * res, north)
    rows.append(
        row("dem10_x", "dem", dpath, dfp, aoi="permian", day=None, bands=["elevation"])
    )
    area = box(west - 0.5, south - 0.5, east + 0.5, north + 0.5)
    wells = [
        {
            "api": "42000001",
            "lon": ax,
            "lat": ay,
        },  # in the flagged rectangle, west: on the ramp
        {
            "api": "42000002",
            "lon": bx,
            "lat": by,
        },  # in the flagged rectangle, east: flat
        {"api": "42000003", "lon": cx, "lat": cy},  # not flagged
        {
            "api": "42000004",
            "lon": -96.0,
            "lat": 32.0,
        },  # under no scene or elevation file
    ]
    return (
        rows,
        {tr.PERMIAN_ID: {"name": "Permian", "kind": "focus", "poly": area}},
        wells,
        res,
    )


def test_wells_are_flagged_and_sloped_over_their_buffer_and_dropped_without_pixels(
    tmp_path, rs
):
    rows, aois, wells, res = q4_fixture(tmp_path)
    boundary = {
        "spud_date_of_last": "2024-01-01",
        "wells_spudded_after": 199,
        "wells_spudded_that_day": 1,
    }
    q4 = tr.truth_q4(rs, rows, aois, wells, boundary, "2000-01-05")
    assert q4["candidates"] == ["42000001", "42000002", "42000003", "42000004"]
    assert (q4["evaluated_wells"], q4["dropped_wells"]) == (3, 1)
    assert q4["dropped_reasons"] == {"no scene or elevation file under the well": 1}
    assert q4["flagged_wells"] == 2 and q4["flag_rate"] == pytest.approx(
        2 / 3, abs=1e-4
    )
    a, b = q4["wells"]  # A (steeper) first among two equally bare wells
    assert (
        (a["api"], b["api"]) == ("42000001", "42000002")
        and a["new_bare_pct"] == 100.0
        and b["new_bare_pct"] == 100.0
    )
    assert (
        a["mean_slope_deg"] == pytest.approx(math.degrees(math.atan(0.3)), abs=0.3)
        and a["steep"] is True
    )
    assert b["mean_slope_deg"] == pytest.approx(0.0, abs=0.3) and b["steep"] is False
    assert q4["steep_flagged_wells"] == 1 and q4["boundary"] == boundary
    assert (
        "s2_14SDD_20230625" not in q4["assets"] and "dem10_x" in q4["assets"]
    )  # the cloudy scene is never read
    assert q4["method"] and q4["run_date"] == "2000-01-05"


def test_the_gate_judges_a_synthetic_q4_truth_end_to_end(tmp_path, rs):
    rows, aois, wells, _ = q4_fixture(tmp_path)
    q4 = tr.truth_q4(rs, rows, aois, wells, {}, "2000-01-05")
    f = tmp_path / "t.json"
    f.write_text(tr.dumps({"gate_version": 3, "q4": q4}))
    try:
        rq.load_truths(f)
        answer = [
            {"api": "42000001", "steep": "true"},
            {"api": "42000002", "steep": "false"},
        ]
        ok, why = rq.check_q4("done", answer, [], chain_required=False)
        assert ok, why
        assert "truth_dropped_wells=1 of 4" in why
        extra = [
            *answer,
            {"api": "42000003", "steep": "false"},
        ]  # a well that is not flagged: jaccard 2 / 3
        assert not rq.check_q4("done", extra, [], chain_required=False)[0]
        # only the steep well, listed as the steep ones: the steep-only reading of the question
        assert rq.check_q4("done", answer[:1], [], chain_required=False)[0]
    finally:
        rq.clear_truths()


def test_wells_and_tiles_selection(tmp_path):
    rows, aois, wells, _ = q4_fixture(tmp_path)
    tiles = tr.pick_tiles(rows, aois[tr.PERMIAN_ID]["poly"])
    assert (
        list(tiles) == ["14SDD"]
        and tiles["14SDD"][2023]["asset_id"] == "s2_14SDD_20230615"
    )
    # a tile with only one summer has no flag
    only23 = [r for r in rows if r["asset_id"] != "s2_14SDD_20240620"]
    assert tr.pick_tiles(only23, aois[tr.PERMIAN_ID]["poly"]) == {}
    with pytest.raises(ValueError, match="Fix: run notebook 03"):
        tr.truth_q4(tr.Rasters(), only23, aois, wells, {}, "x")


def test_the_table_loaders_refuse_odd_names_and_read_the_coverage_rows():
    class Row(dict):
        def asDict(self):
            return dict(self)

    class Frame:
        def __init__(self, rows):
            self.rows = rows

        def collect(self):
            return self.rows

    class Spark:
        def __init__(self):
            self.sql_seen = []

        def sql(self, q):
            self.sql_seen.append(q)
            return Frame(
                [
                    Row(
                        product="s2_l2a",
                        tier="enhanced",
                        best_resolution_m=10.004,
                        first_date="2024-01-27",
                        last_date="2024-03-12",
                        assets=6,
                    )
                ]
            )

    sp = Spark()
    q1 = tr.truth_q1(sp, "c.s.", "2000-01-06")
    assert q1["rows"] == [
        {
            "product": "s2_l2a",
            "tier": "enhanced",
            "best_resolution_m": 10.0,
            "first_date": "2024-01-27",
            "last_date": "2024-03-12",
            "assets": 6,
        }
    ]
    assert "aoi_kind = 'county'" in sp.sql_seen[0] and "Hutchinson" in sp.sql_seen[0]
    with pytest.raises(ValueError, match="plain name"):
        tr.build(sp, catalog="a;b")
    with pytest.raises(SystemExit):
        tr.main(["--only", "q9"], spark=sp)


def test_q3_warns_when_a_total_is_over_one_percent_from_notebook_01():
    ref = tr.NOTEBOOK_01_MEAN_ACRES
    near = {k: v * 1.005 for k, v in ref.items()}
    assert tr.notebook_warnings(near, ref) == []
    off = {
        **near,
        "low_or_worse": ref["low_or_worse"] * 1.02,
        "High": 1,
    }  # High is never checked
    got = tr.notebook_warnings(off, ref)
    assert len(got) == 1 and "low_or_worse" in got[0] and "+2.0%" in got[0]
    both = {
        **near,
        "low_or_worse": ref["low_or_worse"] * 0.97,
        "moderate_low_or_worse": ref["moderate_low_or_worse"] * 1.5,
    }
    assert len(tr.notebook_warnings(both, ref)) == 2


def test_q4_warns_on_a_thin_truth_and_the_warnings_print(capsys):
    assert tr.q4_warnings(10) == [] and tr.q4_warnings(60) == []
    assert (
        "exact match" in tr.q4_warnings(9)[0] and "only 0 wells" in tr.q4_warnings(0)[0]
    )
    found = tr.print_warnings(
        {
            "q4": {"warnings": tr.q4_warnings(3)},
            "q3": {"warnings": []},
            "generated": "x",
        }
    )
    assert len(found) == 1 and found[0].startswith("q4: ")
    assert capsys.readouterr().out.startswith("WARNING: q4: q4 flags only 3 wells")


def test_the_synthetic_q4_truth_is_thin_and_says_so(tmp_path, rs):
    rows, aois, wells, _ = q4_fixture(tmp_path)
    q4 = tr.truth_q4(rs, rows, aois, wells, {}, "2000-01-05")
    assert q4["flagged_wells"] == 2 and "only 2 wells" in q4["warnings"][0]


def test_the_burn_truth_carries_its_warnings(tmp_path, rs, monkeypatch):
    monkeypatch.setattr(tr, "RING_INNER_M", 200)
    monkeypatch.setattr(tr, "RING_OUTER_M", 600)
    monkeypatch.setattr(tr, "MIN_RING_PX", 10)
    rows, aois = burn_fixture(tmp_path)
    q3, _ = tr.truth_burn(rs, rows, aois, "2000-01-03")
    # the synthetic fire is nothing like notebook 01's: both checked totals are far off
    assert len(q3["warnings"]) == 2


def test_the_docstring_names_the_command_and_says_serverless_does_not_run_it():
    doc = tr.__doc__
    assert (
        "spark_python_task on a classic job cluster" in doc and "--new-cluster" in doc
    )
    assert (
        "Serverless does not run it" in doc
        and "--python-task examples/notebooks/raster-genie/genie/truths.py" in doc
    )
