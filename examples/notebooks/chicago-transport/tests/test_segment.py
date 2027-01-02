"""The lot, canopy and vehicle segmentation of Part 4 on synthetic 0.5 m grids (unseen arrays, no LiDAR file)."""
import io

import numpy as np
import pandas as pd
import pytest

from lidar_lots import segment

CELL = 0.5


def _grid(h_m=80, w_m=80, fill=0.0):
    return np.full((int(h_m / CELL), int(w_m / CELL)), fill, dtype="float32")


def _rect(a, row_m, col_m, h_m, w_m, value):
    r0, c0 = int(round(row_m / CELL)), int(round(col_m / CELL))
    a[r0:r0 + int(round(h_m / CELL)), c0:c0 + int(round(w_m / CELL))] = value


def test_ndsm_is_the_surface_less_the_terrain_with_the_terrain_gaps_filled():
    dtm = _grid(fill=180.0)
    dtm[10:20, 10:20] = np.nan                      # no ground return under a roof
    dsm = dtm.copy()
    dsm[10:20, 10:20] = 185.2
    dsm[0, 0] = np.nan                               # no return at all
    out = segment.ndsm(dsm, dtm)
    assert np.allclose(out[10:20, 10:20], 5.2, atol=1e-4)
    assert np.isnan(out[0, 0]) and out[50, 50] == 0.0
    low = dsm.copy()
    low[30, 30] = 179.0                              # a surface below the terrain is height 0, not negative
    assert segment.ndsm(low, _grid(fill=180.0))[30, 30] == 0.0


def _canopy_scene():
    """A fuel canopy (5.2 m, 65 m2, class 6), a trailer plateau (4.1 m, 64 m2, no class 6) and a store (5.1 m, 320 m2)."""
    nd, c6, ndvi = _grid(), _grid(), _grid(fill=0.05)
    _rect(nd, 10, 10, 6.5, 10, 5.2)                 # 6.5 m x 10 m = 65 m2
    _rect(c6, 10, 10, 6.5, 10, 0.98)
    _rect(nd, 40, 10, 4, 16, 4.1)                   # a 53 ft trailer roof seen from above: 4 m x 16 m
    _rect(nd, 40, 45, 16, 20, 5.1)                  # store roof, 320 m2
    _rect(c6, 40, 45, 16, 20, 0.99)
    return nd, c6, ndvi


def test_canopies_finds_one_fuel_canopy_plate_and_rejects_the_trailer_plateau():
    nd, c6, ndvi = _canopy_scene()
    found = segment.canopies(nd, c6, ndvi, cell_m=CELL)
    small = [c for c in found if c["area_m2"] < 100]
    assert len(small) == 1
    c = small[0]
    assert c["area_m2"] == pytest.approx(65.0, abs=1.0) and c["height_m"] == pytest.approx(5.2, abs=0.05)
    assert c["class6_share"] > 0.9
    assert all(abs(f["height_m"] - 4.1) > 0.3 for f in found)        # no trailer roof among the canopies


def test_canopies_drop_a_roof_with_no_ground_seen_under_it_when_the_ground_mask_is_given():
    nd, c6, ndvi = _canopy_scene()
    under = np.zeros_like(nd, dtype=bool)
    under[22:32, 22:40:2] = True                     # ground seen under a third of the canopy (between the pumps), none under the store
    found = segment.canopies(nd, c6, ndvi, cell_m=CELL, ground_seen=under)
    assert [round(c["area_m2"]) for c in found] == [65]


def test_canopies_reject_vegetation_by_ndvi_and_out_of_range_areas():
    nd, c6, ndvi = _grid(120, 120), _grid(120, 120, fill=1.0), _grid(120, 120, fill=0.05)
    _rect(nd, 5, 5, 10, 10, 5.5)                     # 100 m2 but green
    _rect(ndvi, 5, 5, 10, 10, 0.6)
    _rect(nd, 30, 5, 5, 5, 5.5)                      # 25 m2: too small
    _rect(nd, 60, 5, 40, 42, 5.5)                    # 1,680 m2: too big for a canopy
    assert segment.canopies(nd, c6, ndvi, cell_m=CELL) == []


def test_lot_never_grows_past_the_prior_mask():
    nd = _grid()
    ndvi = _grid(fill=0.05)
    slope = _grid(fill=1.0)
    ground = nd < 0.6
    prior = np.zeros_like(nd, dtype=bool)
    prior[20:100, 20:100] = True                     # a 40 m x 40 m lot inside a paved 80 m x 80 m window
    _rect(nd, 30, 30, 4, 16, 4.1)                    # a parked trailer on the lot is lot, not a hole
    mask = segment.lot(nd, ndvi, slope, ground, prior)
    assert not (mask & ~prior).any()
    assert mask.sum() * CELL ** 2 == pytest.approx(1600.0, rel=0.01)


def test_lot_leaves_out_steep_and_green_cells_at_its_edge():
    nd, slope, ndvi = _grid(), _grid(fill=1.0), _grid(fill=0.05)
    prior = np.zeros_like(nd, dtype=bool)
    prior[20:100, 20:100] = True
    ndvi[20:100, 20:40] = 0.5                        # a lawn strip along the west edge of the prior
    slope[90:100, 20:100] = 30.0                     # an embankment along the south edge
    mask = segment.lot(nd, ndvi, slope, nd < 0.6, prior)
    assert mask.sum() * CELL ** 2 == pytest.approx(30 * 35, rel=0.02)


def _row_scene(n_trucks=None, width_m=22.0):
    """A merged row of trailers parked side by side (22 m across the row, 16 m deep), or one trailer alone."""
    nd = _grid(60, 60)
    if n_trucks == 1:
        _rect(nd, 20, 20, 16, 2.6, 4.1)
    else:
        _rect(nd, 20, 20, 16, width_m, 4.1)
    return nd


def test_vehicle_blobs_measure_a_merged_row():
    blobs = segment.vehicle_blobs(_row_scene(), cell_m=CELL)
    assert len(blobs) == 1
    b = blobs[0]
    assert b["length_m"] == pytest.approx(22.0, abs=0.6) and b["width_m"] == pytest.approx(16.0, abs=0.6)
    assert b["area_m2"] == pytest.approx(352.0, rel=0.01) and b["height_m"] == pytest.approx(4.1)


def test_split_rows_splits_a_22_m_merged_row_into_3_5_m_stalls():
    b = segment.vehicle_blobs(_row_scene(), cell_m=CELL)[0]
    stalls = segment.split_rows(b, pitch_m=3.5)
    assert len(stalls) == 6                          # 22 / 3.5 = 6.3
    xs = sorted(x for x, _ in stalls)
    assert np.allclose(np.diff(xs), 3.5, atol=0.05)  # the row runs east-west: stalls step along x
    assert np.mean(xs) == pytest.approx(b["x"], abs=0.05)
    assert len({round(y, 3) for _, y in stalls}) == 1


def test_split_rows_keeps_a_single_trailer_as_one_stall():
    b = segment.vehicle_blobs(_row_scene(n_trucks=1), cell_m=CELL)[0]
    assert len(segment.split_rows(b, pitch_m=3.5)) == 1


def test_vehicle_blobs_ignore_cars_and_roofs():
    nd = _grid(60, 60)
    _rect(nd, 5, 5, 4.5, 1.8, 1.5)                   # a car: below the band
    _rect(nd, 30, 30, 20, 20, 6.0)                   # a roof: above it
    assert segment.vehicle_blobs(nd, cell_m=CELL) == []


def _gtiff(arr, xmin, ymax, epsg, nodata=None):
    import rasterio
    from rasterio.transform import from_origin

    buf = io.BytesIO()
    with rasterio.MemoryFile() as mf:
        with mf.open(driver="GTiff", width=arr.shape[1], height=arr.shape[0], count=1, dtype="float32", crs=f"EPSG:{epsg}",
                     transform=from_origin(xmin, ymax, CELL, CELL), nodata=nodata) as ds:
            ds.write(arr.astype("float32"), 1)
        buf.write(mf.read())
    return buf.getvalue()


def test_site_udf_returns_the_lot_row_and_the_canopy_rows_of_one_site():
    import shapely
    from pyproj import Transformer

    epsg, xmin, ymax = 32616, 440_000.0, 4_612_000.0
    nd, c6, ndvi = _canopy_scene()
    dtm = np.full_like(nd, 180.0)
    dsm = dtm + nd
    gnd = np.where(nd < 0.6, 3.0, 0.0).astype("float32")
    gnd[22:32, 22:40:2] = 1.0                        # ground seen under a third of the fuel canopy
    to_ll = Transformer.from_crs(epsg, 4326, always_xy=True)
    x0, y0, x1, y1 = xmin + 2, ymax - 78, xmin + 78, ymax - 2     # the prior: nearly the whole 80 m window
    ring = [to_ll.transform(x, y) for x, y in ((x0, y0), (x1, y0), (x1, y1), (x0, y1), (x0, y0))]
    pdf = pd.DataFrame([{
        "site_id": 7, "site_class": "truck_stop", "utm_epsg": epsg, "site_lon": ring[0][0], "site_lat": ring[0][1],
        "prior_wkb": shapely.to_wkb(shapely.Polygon(ring)), "prior_source": "osm",
        "dsm": _gtiff(dsm, xmin, ymax, epsg), "dtm": _gtiff(dtm, xmin, ymax, epsg), "ndsm": _gtiff(nd, xmin, ymax, epsg),
        "class6": _gtiff(c6, xmin, ymax, epsg), "ground_n": _gtiff(gnd, xmin, ymax, epsg), "ndvi": _gtiff(ndvi, xmin, ymax, epsg),
    }])
    out = segment.site_udf(pdf)
    assert list(out.columns) == [c.split()[0] for c in segment.SITE_SCHEMA.split(", ")]
    lot = out[out["rec"] == "lot"].iloc[0]
    can = out[out["rec"] == "canopy"]
    assert len(can) == 1 and can.iloc[0]["kind"] == "fuel"
    assert can.iloc[0]["area_m2"] == pytest.approx(65.0, abs=1.0)
    geom = shapely.from_wkb(can.iloc[0]["wkb"])
    assert geom.geom_type in ("Polygon", "MultiPolygon") and -88 < geom.centroid.x < -87
    assert lot["prior_area_m2"] == pytest.approx(76 * 76, rel=0.02)
    assert lot["lot_area_m2"] <= lot["prior_area_m2"] + 1
    assert lot["canopy_m2"] == pytest.approx(65.0, abs=1.0)
    assert lot["building_m2"] == pytest.approx(320.0, rel=0.05)
    assert lot["usable_area_m2"] == pytest.approx(lot["lot_area_m2"] - lot["canopy_m2"] - lot["building_m2"] - lot["landscaping_m2"], abs=1.0)


def test_site_udf_with_no_prior_keeps_the_canopies_near_the_site_point_and_no_lot():
    from pyproj import Transformer

    epsg, xmin, ymax = 32616, 440_000.0, 4_612_000.0
    nd, c6, ndvi = _canopy_scene()
    dtm = np.full_like(nd, 180.0)
    lon, lat = Transformer.from_crs(epsg, 4326, always_xy=True).transform(xmin + 15, ymax - 13)   # on the fuel canopy
    gnd = np.where(nd < 0.6, 3.0, 0.0).astype("float32")
    gnd[22:32, 22:40:2] = 1.0                        # ground seen under a third of the canopy
    pdf = pd.DataFrame([{
        "site_id": 8, "site_class": "ev_dc", "utm_epsg": epsg, "site_lon": lon, "site_lat": lat, "prior_wkb": None, "prior_source": None,
        "dsm": _gtiff(dtm + nd, xmin, ymax, epsg), "dtm": _gtiff(dtm, xmin, ymax, epsg), "ndsm": _gtiff(nd, xmin, ymax, epsg),
        "class6": _gtiff(c6, xmin, ymax, epsg), "ground_n": _gtiff(gnd, xmin, ymax, epsg), "ndvi": None,
    }])
    out = segment.site_udf(pdf)
    lot = out[out["rec"] == "lot"].iloc[0]
    assert pd.isna(lot["lot_area_m2"]) and pd.isna(lot["prior_area_m2"])
    can = out[out["rec"] == "canopy"]
    assert len(can) == 1 and set(can["kind"]) == {"ev"}
    assert lot["canopy_m2"] == pytest.approx(can["area_m2"].sum())


def test_canopies_keep_a_long_canopy_whose_surface_is_rough_and_drop_a_store_with_little_ground_under_it():
    """The real Alsip truck stop: its fuel canopies are long strips (68 m x 9 m) with a rough top (about 0.5 m, the trucks at
    their edges) and ground seen under a third to a half of them; its store sees ground under about a tenth."""
    nd, c6, ndvi = _grid(100, 100), _grid(100, 100), _grid(100, 100, fill=0.05)
    _rect(nd, 10, 10, 9, 68, 5.5)
    nd[20:38, 20:156] += np.where((np.indices((18, 136)).sum(axis=0) % 2) == 0, 0.5, -0.5).astype("float32")
    _rect(c6, 10, 10, 9, 68, 0.6)
    _rect(nd, 50, 10, 26, 36, 5.1)                  # the store, 936 m2
    _rect(c6, 50, 10, 26, 36, 0.8)
    under = np.zeros_like(nd, dtype=bool)
    under[20:38, 20:156:2] = True                    # half of the canopy
    under[100:152:3, 20:92:3] = True                 # a ninth of the store
    found = segment.canopies(nd, c6, ndvi, cell_m=CELL, ground_seen=under)
    assert len(found) == 1
    c = found[0]
    assert c["area_m2"] == pytest.approx(612.0, abs=2.0) and c["rough_m"] > 0.4
    assert c["length_m"] > 4 * c["width_m"]


def test_a_canopy_at_a_truck_stop_is_fuel_whatever_its_shape():
    long_strip = {"length_m": 68.0, "width_m": 9.0}
    assert segment._kind("truck_stop", long_strip) == "fuel"
    assert segment._kind("fuel", {"length_m": 20.0, "width_m": 15.0}) == "fuel"
    assert segment._kind("ev_dc", long_strip) == "ev"
    assert segment._kind("public_parking", long_strip) == "car"
