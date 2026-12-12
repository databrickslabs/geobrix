"""rst_samplepoints: one tile, many points, one call.

Element i of the result is what ``rst_sample`` gives for point i (the same nearest pixel, CRS move, NULL outside and NoData
rule), so every case of the point-read matrix is checked against ``rst_sample`` itself. The rest holds the edges of the
array form (empty, NULL, non-finite, not a point), the NoData rule for a positive and a NaN NoData, and the read pattern:
one open of the source and one read per block that holds a point.
"""

import math
from test.pyrx import test_sample_point_read as _spr
from test.pyrx.test_sample_point_read import _centre, _matrix_cases, _tile, _wkb, _write

import numpy as np
import pytest
import shapely

from databricks.labs.gbx.pyrx import functions as prx
from databricks.labs.gbx.pyrx.core import budget
from databricks.labs.gbx.pyrx.core import open_tile as ot
from databricks.labs.gbx.pyrx.core import ops as ops_core

# the point-read fixtures: a stand-in Spark task, and the counters of opens, reads and encodes
in_one_task = _spr.in_one_task
counters = _spr.counters

SAMPLE = prx._sample_udf.func
SAMPLEPOINTS = prx._samplepoints_udf.func

CASES = [
    "whole file",
    "sub-window",
    "outside the file",
    "band select",
    "pending nodata",
    "pending nodata auto",
    "reprojected point",
    "pending srid",
    "own mask",
    "own mask + pending nodata",
    "window past the edge",
    "clip",
    "warp target",
]


@pytest.mark.parametrize("case", CASES)
def test_each_point_gets_what_rst_sample_gives_it(tmp_path, in_one_task, case):
    """Virtual tiles (whole file, a window, pending band select, NoData and SRID), reprojected points, points outside,
    a three-band raster, an own mask, a clip and a warp: the array form equals rst_sample point by point.
    """
    tile, points = _matrix_cases(tmp_path)[case]
    geoms = [_wkb(*p[:2], srid=p[2] if len(p) > 2 else None) for p in points]
    want = [SAMPLE(tile, g) for g in geoms]
    assert SAMPLEPOINTS(tile, geoms) == want


def test_the_same_values_for_a_materialized_tile_and_wkt_and_a_crs_argument(tmp_path):
    """A materialized tile, WKT and EWKT points, and a `crs` argument for the points that carry no SRID; a point with an
    SRID keeps it over the argument."""
    import rasterio.warp

    data = np.arange(50 * 40, dtype="float32").reshape(1, 50, 40)
    mat = ot.materialize_to_bytes(
        ot._to_virtual_tile(_tile(_write(tmp_path / "m.tif", data, block=16)))
    ).to_row()
    (lon,), (lat,) = rasterio.warp.transform(
        "EPSG:32633", "EPSG:4326", [_centre(7, 9)[0]], [_centre(7, 9)[1]]
    )
    x2, y2 = _centre(30, 45)
    pts = [f"POINT({lon} {lat})", f"SRID=32633;POINT({x2} {y2})"]
    got = SAMPLEPOINTS(mat, pts, "EPSG:4326")
    assert got == [[float(data[0, 9, 7])], [float(data[0, 45, 30])]]
    assert got == [SAMPLE(mat, p, "EPSG:4326") for p in pts]


def test_empty_null_and_non_finite_points(tmp_path):
    data = np.ones((1, 20, 20), "float32")
    tile = _tile(_write(tmp_path / "e.tif", data, block=16))
    inside = _wkb(*_centre(3, 3))
    assert SAMPLEPOINTS(tile, []) == []
    assert SAMPLEPOINTS(tile, None) is None
    assert SAMPLEPOINTS(None, [inside]) is None
    odd = [
        None,
        "POINT EMPTY",
        shapely.to_wkb(shapely.Point(math.nan, math.nan)),
        shapely.to_wkb(shapely.Point(math.inf, 4999995.0)),
        inside,
    ]
    assert SAMPLEPOINTS(tile, odd) == [None, None, None, None, [1.0]]


def test_a_geometry_that_is_not_a_point_raises(tmp_path):
    tile = _tile(_write(tmp_path / "p.tif", np.ones((1, 8, 8), "float32"), block=16))
    with pytest.raises(ValueError, match="POINT"):
        SAMPLEPOINTS(tile, [_wkb(*_centre(1, 1)), "LINESTRING(0 0, 1 1)"])


@pytest.mark.parametrize("nodata", [9999.0, 255.0, math.nan])
def test_a_band_on_nodata_is_null_for_a_positive_or_nan_nodata(tmp_path, nodata):
    """A positive NoData is NoData (NULL), not a value; a NaN NoData marks a NaN pixel as NoData."""
    data = np.full((2, 16, 16), 7.0, "float32")
    data[0, 2, 3] = nodata
    data[1, 5, 6] = nodata
    tile = _tile(_write(tmp_path / "nd.tif", data, nodata=nodata, block=16))
    got = SAMPLEPOINTS(
        tile, [_wkb(*_centre(3, 2)), _wkb(*_centre(6, 5)), _wkb(*_centre(0, 0))]
    )
    assert got == [[None, 7.0], [7.0, None], [7.0, 7.0]]


def test_one_open_and_one_read_per_block_with_points(tmp_path, in_one_task, counters):
    """2,000 points over a 1024 x 1024 tile of 256 x 256 blocks, points in 5 of its 16 blocks: one open, five reads, no
    encode, and the values of the file."""
    rng = np.random.default_rng(11)
    data = rng.normal(100, 5, (1, 1024, 1024)).astype("float32")
    tile = _tile(_write(tmp_path / "b.tif", data, block=256))
    blocks = [(0, 0), (1, 2), (3, 3), (2, 0), (0, 3)]
    cells = []
    for bc, br in blocks:
        for _ in range(400):
            cells.append(
                (
                    bc * 256 + int(rng.integers(0, 256)),
                    br * 256 + int(rng.integers(0, 256)),
                )
            )
    reads = []
    real = ot._WindowPointView.read

    def _read(self, *a, **kw):
        reads.append(kw.get("window"))
        return real(self, *a, **kw)

    import unittest.mock

    counters.update(opens=0, read_bytes=0, encodes=0)
    with unittest.mock.patch.object(ot._WindowPointView, "read", _read):
        got = SAMPLEPOINTS(tile, [_wkb(*_centre(c, r)) for c, r in cells])
    assert got == [[float(data[0, r, c])] for c, r in cells]
    assert counters["opens"] == 1 and counters["encodes"] == 0
    assert len(reads) == len(blocks)


def test_dense_points_under_the_cap_are_read_in_one_call(
    tmp_path, in_one_task, counters
):
    """Points in 3 of the 4 blocks of their box: one read of the box (GDAL fetches the blocks together), the same values;
    the same points under a cap smaller than the box go block by block."""
    import unittest.mock

    rng = np.random.default_rng(12)
    data = rng.normal(100, 5, (1, 512, 512)).astype("float32")
    tile = _tile(_write(tmp_path / "d.tif", data, block=256))
    cells = [(10, 20), (300, 40), (20, 400), (260, 30), (5, 270)]
    reads = []
    real = ot._WindowPointView.read

    def _read(self, *a, **kw):
        reads.append(kw.get("window"))
        return real(self, *a, **kw)

    want = [[float(data[0, r, c])] for c, r in cells]
    with unittest.mock.patch.object(ot._WindowPointView, "read", _read):
        assert SAMPLEPOINTS(tile, [_wkb(*_centre(c, r)) for c, r in cells]) == want
        assert len(reads) == 1
        reads.clear()
        with unittest.mock.patch.object(budget, "tile_read_cap", lambda: 256 * 256 * 4):
            assert SAMPLEPOINTS(tile, [_wkb(*_centre(c, r)) for c, r in cells]) == want
        assert len(reads) == 3


def test_a_block_over_the_read_cap_is_read_a_pixel_at_a_time(tmp_path, monkeypatch):
    """A block larger than the tile read cap (a striped file of one strip) is not read whole: its points read one pixel
    each, with the same values."""
    data = np.arange(64 * 64, dtype="float32").reshape(1, 64, 64)
    tile = _tile(_write(tmp_path / "s.tif", data, block=64))
    cells = [(1, 2), (60, 61), (33, 7)]
    want = [[float(data[0, r, c])] for c, r in cells]
    monkeypatch.setattr(
        budget, "tile_read_cap", lambda: 64
    )  # bytes: under one block of 64 x 64 float32
    shapes = []
    real = ops_core._block_shape
    monkeypatch.setattr(
        ops_core, "_block_shape", lambda ds: shapes.append(real(ds)) or real(ds)
    )
    assert SAMPLEPOINTS(tile, [_wkb(*_centre(c, r)) for c, r in cells]) == want
    assert shapes == [(64, 64)]


def test_in_spark_the_registered_function_takes_an_array_of_points(spark, tmp_path):
    """The SQL function on a DataFrame: points grouped per tile with collect_list, zipped back to their ids."""
    from pyspark.sql import functions as F

    from databricks.labs import gbx

    gbx.register(spark)
    data = np.arange(32 * 32, dtype="float32").reshape(1, 32, 32)
    path = _write(tmp_path / "sp.tif", data, block=16)
    cells = [(i, (3 * i) % 32) for i in range(30)]
    pts = spark.createDataFrame(
        [(f"p{i}", _wkb(*_centre(c, r))) for i, (c, r) in enumerate(cells)],
        "id string, geom binary",
    )
    tiles = spark.range(1).select(F.expr(f"gbx_rst_fromfile('{path}')").alias("tile"))
    out = (
        tiles.crossJoin(pts)
        .groupBy("tile")
        .agg(F.collect_list(F.struct("id", "geom")).alias("w"))
        .selectExpr("inline(arrays_zip(w.id, gbx_rst_samplepoints(tile, w.geom)))")
        .toDF("id", "vals")
        .collect()
    )
    got = {r["id"]: r["vals"][0] for r in out}
    assert got == {f"p{i}": float(data[0, r, c]) for i, (c, r) in enumerate(cells)}


def test_the_batch_parse_reads_each_array_form_as_parse_geom_does():
    """WKB and EWKB, WKT, EWKT and a mix: the one-call parse gives parse_geom's geometry (and SRID) per element; a NULL or
    empty element is None."""
    from databricks.labs.gbx._geom import parse_geom

    p = shapely.Point(1.5, 2.5)
    e = shapely.set_srid(shapely.Point(3.0, 4.0), 4326)
    forms = [
        [shapely.to_wkb(p), None, b"", shapely.to_wkb(e, include_srid=True)],
        ["POINT (1.5 2.5)", None, "", "POINT EMPTY"],
        ["SRID=4326;POINT (3 4)", "POINT (1.5 2.5)", None],
        [shapely.to_wkb(p), "POINT (1.5 2.5)"],
    ]
    for items in forms:
        got = prx._parse_point_array(items, parse_geom)
        want = [None if (x is None or not len(x)) else parse_geom(x) for x in items]
        assert len(got) == len(want)
        for g, w in zip(got, want):
            if w is None:
                assert g is None
            else:
                assert g.equals_exact(w, 0) or (g.is_empty and w.is_empty)
                assert shapely.get_srid(g) == shapely.get_srid(w)
