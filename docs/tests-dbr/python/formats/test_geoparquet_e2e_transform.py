"""GeoParquet end to end on Databricks: to_crs (the product's st_transform and GeoBrix's Python transform), GeoArrow
decoding, covering recomputation, NULL and EMPTY rows, and UDF reuse. The timings of the same paths on 1M rows are in
test_geoparquet_perf.py. Each test names the must-cover item it answers.
"""

import json
import sys
from pathlib import Path

import pytest
import shapely

sys.path.insert(0, str(Path(__file__).parent))
from _gpq_files import BOUNDS, ENCODINGS, close_to, geoms, mover  # noqa: E402
from _helpers import simple, wkb_rows  # noqa: E402

from databricks.labs.gbx.geoparquet import GeoParquetWarning, gbx_geoparquet_read  # noqa: E402

EXPECTED = json.loads((Path(__file__).parent / "fixtures" / "expected.json").read_text())
DOUBLE_BBOX = "struct<xmin:double,ymin:double,xmax:double,ymax:double>"


def fx(gpq, name):
    return f"{gpq.fixtures}/{name}.parquet"


def _expected_geoms(name):
    return geoms(EXPECTED[name]["expected"]["wkt"])


@pytest.mark.parametrize("name, src, target, atol",
                         [("b_geom_epsg_27700", 27700, 4326, 1e-4), ("b_geom_epsg_27700", 27700, 3857, 10.0),
                          ("b_geom_epsg_4269", 4269, 4326, 1e-4), ("b_geom_epsg_3857", 3857, 27700, 10.0)])  # fmt: skip
def test_to_crs_through_st_transform_matches_pyproj(gpq, rec, name, src, target, atol):
    """Item 3: the product's st_transform against pyproj, on a point, a line, a polygon and a NULL row. The tolerance
    only separates a wrong CRS from a datum-shift difference; the record keeps the largest difference."""
    df = gbx_geoparquet_read(gpq.spark, fx(gpq, name), to_crs=target)
    assert simple(df) == f"geometry({target})" and "g_srid_proj" not in df.columns
    move = mover(src, target)
    want = [None if g is None else move(g) for g in _expected_geoms(name)]
    worst = close_to(wkb_rows(df), want, atol=atol)
    rec(f"i3_accuracy_{src}_{target}", worst, unit="CRS units")


def test_to_crs_recomputes_the_covering_and_nulls_it_for_null_rows(gpq):
    """Item 3: the covering of a transformed file is recomputed over the new geometry (DOUBLE), NULL for a NULL row."""
    for target in (4326, 3857):
        df = gbx_geoparquet_read(gpq.spark, fx(gpq, "b_gpq11_projjson_27700_bbox"), to_crs=target)
        assert simple(df) == f"geometry({target})" and simple(df, "bbox") == DOUBLE_BBOX
        rows = df.orderBy("id").selectExpr("bbox.xmin = st_xmin(g)", "bbox.ymin = st_ymin(g)", "bbox.xmax = st_xmax(g)",
                                           "bbox.ymax = st_ymax(g)", "bbox IS NULL", "g IS NULL").collect()  # fmt: skip
        for r in rows[:3]:
            assert tuple(r) == (True, True, True, True, False, False), (target, tuple(r))
        assert tuple(rows[3])[4:] == (True, True), (target, tuple(rows[3]))  # the NULL row: NULL covering


def test_to_crs_on_empty_and_null_rows(gpq, built):
    """Items 3 and 16: EMPTY and NULL rows survive st_transform (EMPTY stays EMPTY, NULL stays NULL) and have a NULL
    covering after the covering is recomputed; the other rows are right."""
    df = gbx_geoparquet_read(gpq.spark, built.files["wkb_27700_edges"], to_crs=4326)
    flags = df.orderBy("id").selectExpr("g IS NULL", "coalesce(st_isempty(g), false)", "bbox IS NULL").collect()
    assert [tuple(r) for r in flags] == [(False, False, False), (False, True, True), (False, True, True),
                                         (True, False, True), (False, False, False)]  # fmt: skip
    move = mover(27700, 4326)
    want = [move(g) if g is not None and not g.is_empty else g for g in geoms(["POINT (530000 180000)", "POINT EMPTY",
            "POLYGON EMPTY", None, "POLYGON ((530000 180000, 531000 180000, 531000 181000, 530000 181000, 530000 180000))"])]  # fmt: skip
    close_to(wkb_rows(df), want, atol=1e-4)


# the sources of a CRS no SRID names: a 2.0 logical-type file (the st_asbinary branch), 1.x WKB, and an IGNF code
@pytest.mark.parametrize("name", ["logical_lcc_edges", "wkb_lcc_edges"])
def test_to_crs_from_a_custom_crs_keeps_z_and_empties(gpq, built, rec, name):
    """Item 4: a GEOMETRY(0) column with CRS text, 2.0 logical and 1.x: NULL and EMPTY rows, a Z row, then the
    coordinates against the lon/lat the file was made from (the Python transform runs as an Arrow UDF where the
    client has one)."""
    with pytest.warns(GeoParquetWarning):
        assert simple(gbx_geoparquet_read(gpq.spark, built.files[name])) == "geometry(0)"
    df = gbx_geoparquet_read(gpq.spark, built.files[name], to_crs=4326)
    assert simple(df) == "geometry(4326)" and df.count() == 6
    worst = close_to(wkb_rows(df), built.truth[name], atol=1e-7)
    rows = wkb_rows(df)
    assert shapely.has_z(shapely.from_wkb(rows[0])) and not shapely.has_z(shapely.from_wkb(rows[1]))  # Z kept, never invented
    rec(f"i4_{name}_max_diff_deg", worst)


def test_to_crs_from_an_authority_code_databricks_has_no_srid_for(gpq, rec):
    """Item 4: ``IGNF:LAMB93`` loads as GEOMETRY(0) with its code in ``g_srid_proj`` and to_crs transforms from it."""
    path = fx(gpq, "a_geom_ignf_lamb93")
    with pytest.warns(GeoParquetWarning):
        plain = gbx_geoparquet_read(gpq.spark, path)
    assert plain.select("g_srid_proj").first()[0] == "IGNF:LAMB93"
    df = gbx_geoparquet_read(gpq.spark, path, to_crs=4326)
    move = mover("IGNF:LAMB93", 4326)
    want = [None if g is None else move(g) for g in _expected_geoms("a_geom_ignf_lamb93")]
    rec("i4_ignf_max_diff_deg", close_to(wkb_rows(df), want, atol=1e-7))


def test_to_crs_on_the_checked_in_lcc_file(gpq):
    """Item 4: the 2.0 logical LCC fixture, checked-in rows: a point, a line, a polygon and a NULL come back in 4326."""
    df = gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/extra/gpq20_lcc.parquet", to_crs="EPSG:4326")
    rows = wkb_rows(df)
    assert rows[3] is None and all(r is not None for r in rows[:3])
    point = shapely.from_wkb(rows[0])  # row 1 is the point; st_x refuses the line and the polygon rows
    assert (round(point.x, 6), round(point.y, 6)) == (-95.0, 39.0)


@pytest.mark.parametrize("enc", ENCODINGS)
def test_geoarrow_decodes_every_encoding_with_z_empty_and_null(gpq, built, enc):
    """Item 5: each GeoArrow encoding, with a Z value, an EMPTY, a NULL and a second value, is the WKB its shapely
    twin is, on this client (Arrow UDF where available)."""
    name = f"geoarrow_z_{enc}"
    df = gbx_geoparquet_read(gpq.spark, built.files[name])
    assert simple(df) == "geometry(4326)" and df.count() == 4
    assert df.schema["g"].metadata["geoparquet"]["encoding"] == enc
    close_to(wkb_rows(df), built.truth[name], atol=0, ztol=0)


@pytest.mark.parametrize("enc", ENCODINGS)
def test_geoarrow_with_to_crs_decodes_then_transforms(gpq, built, rec, enc):
    """Item 5: GeoArrow in the custom LCC CRS with to_crs (the decode UDF, then the transform UDF) and GeoArrow in
    4326 with to_crs=3857 (the decode UDF, then st_transform)."""
    name = f"geoarrow_lcc_{enc}"
    df = gbx_geoparquet_read(gpq.spark, built.files[name], to_crs=4326)
    assert simple(df) == "geometry(4326)"
    rec(f"i5_{enc}_lcc_max_diff_deg", close_to(wkb_rows(df), built.truth[name], atol=1e-7))
    plain = f"geoarrow_z_{enc}"
    moved = gbx_geoparquet_read(gpq.spark, built.files[plain], to_crs=3857)
    move = mover(4326, 3857)
    want = [None if g is None else (g if g.is_empty else move(g)) for g in geoms(built.truth[plain])]
    close_to(wkb_rows(moved), want, atol=1e-2, same_z=False)  # whether st_transform keeps Z is not this test's question


def test_geoarrow_batch_with_an_empty_ring_falls_back_to_the_row_function(gpq, built):
    """Item 14: a polygon batch with one odd row (an empty ring) decodes row by row, every other row exact."""
    df = gbx_geoparquet_read(gpq.spark, built.files["geoarrow_oddring"])
    close_to(wkb_rows(df), built.truth["geoarrow_oddring"], atol=0)


@pytest.mark.parametrize("name, want_type, non_null", [
    ("nullheavy_wkb", "geometry(27700)", 20), ("allnull_wkb", "geometry(27700)", 0),
    ("nullheavy_geoarrow_polygon", "geometry(4326)", 20), ("allnull_geoarrow_point", "geometry(4326)", 0)])  # fmt: skip
def test_null_heavy_and_all_null_columns(gpq, built, name, want_type, non_null):
    """Item 12: a column that is mostly or only NULL reads, with and without to_crs, on the WKB and the GeoArrow path."""
    df = gbx_geoparquet_read(gpq.spark, built.files[name])
    assert simple(df) == want_type and df.where("g IS NOT NULL").count() == non_null
    target = 4326 if "27700" in want_type else 3857
    moved = gbx_geoparquet_read(gpq.spark, built.files[name], to_crs=target)
    assert simple(moved) == f"geometry({target})" and moved.where("g IS NOT NULL").count() == non_null
    assert moved.count() == df.count()


def test_all_null_geoarrow_in_a_custom_crs_with_to_crs(gpq, built):
    """Item 12: the Python transform over a batch that is all NULL returns NULLs, not an error."""
    df = gbx_geoparquet_read(gpq.spark, built.files["allnull_geoarrow_point_lcc"], to_crs=4326)
    assert simple(df) == "geometry(4326)" and df.count() == 50 and df.where("g IS NOT NULL").count() == 0


def test_float32_covering_loses_no_edge_row_after_to_crs(gpq, built):
    """Item 15: an Overture-style FLOAT covering is kept as the file has it without to_crs; after to_crs it is
    recomputed as DOUBLE, so a bbox filter on a row's own bounds never drops that row."""
    path = built.files["wkb_float32_covering"]
    plain = gbx_geoparquet_read(gpq.spark, path)
    assert simple(plain, "bbox") == "struct<xmin:float,ymin:float,xmax:float,ymax:float>"
    df = gbx_geoparquet_read(gpq.spark, path, to_crs=3857)
    assert simple(df, "bbox") == DOUBLE_BBOX and df.count() == 300
    inside = df.where("bbox.xmin <= st_xmin(g) AND bbox.ymin <= st_ymin(g) AND bbox.xmax >= st_xmax(g) AND bbox.ymax >= st_ymax(g)")
    assert inside.count() == 300
    rows = df.orderBy("id").limit(12).selectExpr("id", *[f"st_{b}(g) AS {b}" for b in BOUNDS]).collect()
    for r in rows:  # a filter on the exact bounds of one row finds that row (repr of a float round-trips)
        hit = df.where(f"bbox.xmin <= {r.xmin!r} AND bbox.ymin <= {r.ymin!r} AND bbox.xmax >= {r.xmax!r} AND "
                       f"bbox.ymax >= {r.ymax!r} AND id = {r.id}").count()  # fmt: skip
        assert hit == 1, r


def test_udfs_are_reused_across_reads_in_one_session(gpq, built):
    """Item 11: the UDF names are per encoding and per source CRS and target; a second read of the same file, and a
    read with another target, in the same session, each get the right rows."""
    name = "geoarrow_lcc_polygon"
    first = gbx_geoparquet_read(gpq.spark, built.files[name], to_crs=4326)
    second = gbx_geoparquet_read(gpq.spark, built.files[name], to_crs=4326)
    other = gbx_geoparquet_read(gpq.spark, built.files[name], to_crs=3857)
    again = gbx_geoparquet_read(gpq.spark, built.files["geoarrow_z_polygon"])
    a, b = wkb_rows(first), wkb_rows(second)
    assert a == b
    close_to(wkb_rows(first), built.truth[name], atol=1e-7)  # still right after `other` registered its own UDF
    move = mover(4326, 3857)
    close_to(wkb_rows(other), [None if g is None else (g if g.is_empty else move(g)) for g in geoms(built.truth[name])], atol=1e-2)
    close_to(wkb_rows(again), built.truth["geoarrow_z_polygon"], atol=0, ztol=0)


@pytest.mark.smoke
def test_smoke_geoarrow_and_to_crs(gpq, built):
    """DBR 17.3 and Serverless environment 5: the GeoArrow decode, st_transform and the Python transform each run."""
    close_to(wkb_rows(gbx_geoparquet_read(gpq.spark, built.files["geoarrow_z_point"])), built.truth["geoarrow_z_point"], atol=0, ztol=0)
    moved = gbx_geoparquet_read(gpq.spark, fx(gpq, "b_geom_epsg_27700"), to_crs=4326)
    assert simple(moved) == "geometry(4326)" and moved.count() == 4
    custom = gbx_geoparquet_read(gpq.spark, built.files["geoarrow_lcc_point"], to_crs=4326)
    close_to(wkb_rows(custom), built.truth["geoarrow_lcc_point"], atol=1e-7)
