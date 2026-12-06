"""GeoParquet end to end on Databricks (design 6.4), the reader: every fixture, the options, the field metadata, odd
names, GEOGRAPHY, SRID 0 and EMPTY geometries.

Full run: DBR 18, DBR 19 and Serverless environment 6 (--markers "not slow"). Smoke run: DBR 17.3 and Serverless
environment 5 (--markers smoke). The siblings test_geoparquet_e2e_{transform,evaluate,write,streams}.py hold the rest;
test_geoparquet_perf.py holds the timings and the large writes.

What differs by runtime is read from the session's capabilities (``gpq.caps``: probe queries), never from the version.
Each measurement a test takes is recorded with ``rec`` (see _records.py); a record is not a gate.
"""

import json
import sys
from pathlib import Path

import pytest
import shapely

sys.path.insert(0, str(Path(__file__).parent))
from _gpq_files import close_to  # noqa: E402
from _helpers import condition_of, footer_facts, logical_types, save_table, simple, wkb_rows  # noqa: E402

from databricks.labs.gbx.core.crs import crs_equal  # noqa: E402
from databricks.labs.gbx.geoparquet import (  # noqa: E402
    GeoParquetError,
    GeoParquetWarning,
    gbx_geoparquet_evaluate,
    gbx_geoparquet_read,
    reader,
)

EXPECTED = json.loads((Path(__file__).parent / "fixtures" / "expected.json").read_text())

# fixture id -> the type of column g with default options (design tables 3.1 and 3.2); the same on every runtime
READ_TYPES = {
    "b_geom_crs_absent": "geometry(4326)", "b_geom_crs_empty": "geometry(0)", "b_geom_epsg_4326": "geometry(4326)",
    "b_geom_ogc_crs84": "geometry(4326)", "b_geom_epsg_27700": "geometry(27700)",
    "b_geom_epsg_lower_27700": "geometry(27700)", "b_geom_esri_102100": "geometry(102100)",
    "b_geom_epsg_3857": "geometry(3857)", "b_geom_epsg_4269": "geometry(4269)", "b_geom_srid_27700": "geometry(27700)",
    "b_geom_SRID_27700_upper": "geometry(27700)", "b_geom_SRID_0_upper": "geometry(0)", "b_geom_srid_0": "geometry(0)",
    "b_geom_projjson_27700_id": "geometry(27700)", "b_geom_projjson_27700_noid": "geometry(27700)",
    "b_geom_projjson_crs84": "geometry(4326)", "b_geom_projjson_key_27700": "geometry(27700)",
    "b_geom_wkt2_27700": "geometry(27700)", "b_geog_crs_absent_alg_absent": "geometry(4326)",
    "b_geog_SRID_4326_upper": "geometry(4326)", "b_geog_spherical": "geometry(4326)",
    "b_geog_vincenty": "geometry(4326)", "b_geog_thomas": "geometry(4326)", "b_geog_andoyer": "geometry(4326)",
    "b_geog_karney": "geometry(4326)", "b_geog_epsg_4326_spherical": "geometry(4326)",
    "b_geog_ogc_crs84_spherical": "geometry(4326)", "b_geog_epsg_4269_spherical": "geometry(4269)",
    "b_gpq10_projjson_27700": "geometry(27700)", "b_gpq10_crs_omitted": "geometry(4326)",
    "b_gpq11_projjson_27700_bbox": "geometry(27700)", "b_gpq20_logical_epsg_27700": "geometry(27700)",
    "b_gpq20_logical_projjson_27700": "geometry(27700)", "a_geom_ogc_crs83": "geometry(4269)",
    "a_geom_ogc_crs27": "geometry(4267)", "a_geom_epsg_4269": "geometry(4269)", "a_geom_epsg_4267": "geometry(4267)",
    "a_geom_esri_102003": "geometry(102003)", "a_geom_ignf_lamb93": "geometry(0)",
    "a_geom_epsg_999999": "geometry(0)", "a_geog_ogc_crs83": "geometry(4269)", "a_geog_ogc_crs27": "geometry(4267)",
    "a_geog_epsg_4267": "geometry(4267)",
}  # fmt: skip
# the columns that keep a full CRS text beside the SRID: a PROJJSON or WKT2 definition (also when its SRID is exact),
# and a code Databricks has no SRID for (design table 4.4)
HAS_TEXT = {
    "a_geom_epsg_999999", "a_geom_ignf_lamb93", "b_geom_projjson_27700_id", "b_geom_projjson_27700_noid",
    "b_geom_projjson_crs84", "b_geom_projjson_key_27700", "b_geom_wkt2_27700", "b_gpq10_projjson_27700",
    "b_gpq11_projjson_27700_bbox", "b_gpq20_logical_projjson_27700",
}  # fmt: skip
SMOKE = ("b_geom_epsg_27700", "b_geom_projjson_27700_id", "b_gpq11_projjson_27700_bbox")
# the columns the reader warns about: SRID 0 because the CRS is empty or no SRID names it (``SRID:0`` is a stated 0)
WARNS = ("b_geom_crs_empty", "a_geom_ignf_lamb93", "a_geom_epsg_999999")


def fx(gpq, name):
    return f"{gpq.fixtures}/{name}.parquet"


def _want_hex(gpq, name, srid):
    out = []
    for w in EXPECTED[name]["expected"]["wkt"]:
        q = None if w is None else f"SELECT hex(st_asbinary(st_geomfromwkt('{w}', {srid})))"
        out.append(None if q is None else gpq.spark.sql(q).first()[0])
    return out


def _check_read(gpq, name):
    df = gbx_geoparquet_read(gpq.spark, fx(gpq, name))
    kind = simple(df)
    assert kind == READ_TYPES[name], (name, kind)
    srid = int(kind.split("(")[1].rstrip(")"))
    got = [r[0] for r in df.selectExpr("hex(st_asbinary(g))").orderBy("id").collect()]
    assert got == _want_hex(gpq, name, srid), name
    assert ("g_srid_proj" in df.columns) == (name in HAS_TEXT), (name, df.columns)
    return df


@pytest.mark.parametrize("name", sorted(READ_TYPES))
def test_reader_over_every_fixture(gpq, name):
    """Item 1: the output type of every CRS form (an authority code, PROJJSON, WKT2, an empty crs, SRID forms), the
    ``g_srid_proj`` column where the file's CRS has a text, and the rows byte for byte."""
    if name in WARNS:  # a CRS Databricks has no SRID for: the reader says so, with a Fix
        with pytest.warns(GeoParquetWarning, match=r"GEOMETRY\(0\).*Fix:"):
            df = _check_read(gpq, name)
    else:
        df = _check_read(gpq, name)
    if name in HAS_TEXT and name.endswith("27700_id"):
        text = df.select("g_srid_proj").first()[0]
        assert crs_equal(text, "EPSG:27700")


def test_custom_lcc_crs_keeps_its_text_at_srid_0(gpq):
    """Item 1: a custom Lambert conformal conic CRS no SRID names: GEOMETRY(0) and the PROJJSON in ``g_srid_proj``,
    for a 2.0 logical-type file and for a 1.1 WKB file alike, with the same rows."""
    for name in ("gpq20_lcc", "gpq11_lcc"):
        with pytest.warns(GeoParquetWarning, match="Fix:"):
            df = gbx_geoparquet_read(gpq.spark, f"{gpq.fixtures}/extra/{name}.parquet")
        assert simple(df) == "geometry(0)" and df.dtypes[df.columns.index("g_srid_proj")][1] == "string", name
        texts = {r[0] for r in df.select("g_srid_proj").collect()}
        assert len(texts) == 1 and json.loads(texts.pop())["type"] in ("ProjectedCRS", "BoundCRS"), name
    a = wkb_rows(gbx_geoparquet_read(gpq.spark, f"{gpq.fixtures}/extra/gpq20_lcc.parquet"))
    b = wkb_rows(gbx_geoparquet_read(gpq.spark, f"{gpq.fixtures}/extra/gpq11_lcc.parquet"))
    assert a == b and a[3] is None and a[0] is not None


@pytest.mark.smoke
@pytest.mark.parametrize("name", SMOKE)
def test_smoke_read(gpq, name):
    _check_read(gpq, name)


def test_covering_values_are_unchanged_without_to_crs(gpq):
    """Item 2: a 1.x WKB file with PROJJSON 27700 and a covering reads as a real GEOMETRY(27700), and its covering
    column keeps the file's values and types (here DOUBLE) and the field metadata that names its geometry."""
    import pyarrow.parquet as pq

    path = fx(gpq, "b_gpq11_projjson_27700_bbox")
    df = gbx_geoparquet_read(gpq.spark, path)
    assert simple(df) == "geometry(27700)" and simple(df, "bbox") == "struct<xmin:double,ymin:double,xmax:double,ymax:double>"
    assert df.schema["bbox"].metadata["geoparquet"] == {"covering_of": "g"}
    want = pq.read_table(path).sort_by("id")["bbox"].to_pylist()
    got = [None if r[0] is None else r[0].asDict() for r in df.orderBy("id").select("bbox").collect()]
    assert got == want and got[3] is None


def test_capability_probes_match_the_runtime(gpq, rec):
    """The session's capabilities agree with a direct probe of each type, which the test runs itself."""

    def direct(type_text):
        try:
            gpq.spark.sql(f"SELECT typeof(CAST(NULL AS {type_text}))").collect()
            return True
        except Exception as e:  # only an invalid-SRID refusal is an answer; anything else propagates
            if (condition_of(e) or "").endswith("INVALID_SRID_VALUE") or "INVALID_CRS_VALUE" in str(e):
                return False
            raise

    assert gpq.caps.geometry_ok(27700) and not gpq.caps.geometry_ok(999999)
    for srid in (4326, 4269, 4267):
        assert gpq.caps.geography_ok(srid) == direct(f"GEOGRAPHY({srid})"), srid
    assert gpq.caps.geography_ok(4326)
    rec("caps", {"geography_4269": gpq.caps.geography_ok(4269), "geography_4267": gpq.caps.geography_ok(4267),
                 "geometry_102100": gpq.caps.geometry_ok(102100)})  # fmt: skip


def test_as_geography_from_a_logical_file(gpq):
    """Item 6: GEOGRAPHY(4326) from a logical GEOGRAPHY file."""
    df = gbx_geoparquet_read(gpq.spark, fx(gpq, "b_geog_spherical"), as_geography=True)
    assert simple(df) == "geography(4326)"
    hexes = [r[0] for r in df.selectExpr("hex(st_asbinary(g))").orderBy("id").collect()]
    assert hexes == _want_hex(gpq, "b_geog_spherical", 4326)


def test_as_geography_from_wkb_file(gpq, built):
    """Item 6: GEOGRAPHY(4326) from a 1.1 WKB file with spherical edges."""
    df = gbx_geoparquet_read(gpq.spark, built.files["wkb_spherical_4326"], as_geography=True)
    assert simple(df) == "geography(4326)" and df.count() == 3
    rows = [None if r[0] is None else bytes(r[0]) for r in df.orderBy("id").selectExpr("st_asbinary(g)").collect()]
    close_to(rows, built.truth["wkb_spherical_4326"], atol=0)
    assert simple(gbx_geoparquet_read(gpq.spark, built.files["wkb_spherical_4326"])) == "geometry(4326)"


def test_as_geography_warns_for_non_spherical_edges(gpq):
    """Item 6: VINCENTY edges load as spherical GEOGRAPHY with a warning that names them and a Fix."""
    with pytest.warns(GeoParquetWarning, match=r"(?i)vincenty.*loaded as spherical.*Fix:|spherical.*Fix:"):
        df = gbx_geoparquet_read(gpq.spark, fx(gpq, "b_geog_vincenty"), as_geography=True)
    assert simple(df) == "geography(4326)"


def test_as_geography_4269_by_runtime(gpq):
    """Item 6: GEOGRAPHY(4269) loads where the runtime takes it (DBR 19, Serverless environment 6) and is refused,
    naming the type, where it does not (DBR 18)."""
    path = fx(gpq, "b_geog_epsg_4269_spherical")
    if gpq.caps.geography_ok(4269):
        assert simple(gbx_geoparquet_read(gpq.spark, path, as_geography=True)) == "geography(4269)"
    else:
        with pytest.raises(GeoParquetError, match=r"refuses GEOGRAPHY\(4269\).*Fix:"):
            gbx_geoparquet_read(gpq.spark, path, as_geography=True)
    assert simple(gbx_geoparquet_read(gpq.spark, path)) == "geometry(4269)"  # GEOMETRY(4269) loads everywhere


def test_to_crs_with_as_geography_is_refused(gpq):
    with pytest.raises(GeoParquetError, match=r"to_crs does not transform GEOGRAPHY.*Fix:"):
        gbx_geoparquet_read(gpq.spark, fx(gpq, "b_geog_spherical"), as_geography=True, to_crs=3857)


def test_field_metadata_on_every_geometry_and_covering_column(gpq, built, rec):
    """Item 7: the field metadata the reader attaches (null crs and orientation included) is there on this client, on
    the geometry and the covering column, and survives a select and a Delta table."""
    path = fx(gpq, "b_gpq11_projjson_27700_bbox")
    df = gbx_geoparquet_read(gpq.spark, path)
    meta = df.schema["g"].metadata["geoparquet"]
    assert (meta["version"], meta["edges"], meta["encoding"]) == ("1.1.0", "planar", "WKB")
    assert "orientation" in meta and meta["orientation"] is None and json.loads(meta["crs"])["type"] == "ProjectedCRS"
    assert df.schema["bbox"].metadata["geoparquet"] == {"covering_of": "g"}
    assert df.select("g", "bbox").schema["g"].metadata == df.schema["g"].metadata
    table = f"{gpq.catalog}.{gpq.schema}.meta_delta"
    save_table(df, table, rec)
    back = gpq.spark.table(table)
    assert back.schema["g"].metadata["geoparquet"] == meta and back.schema["bbox"].metadata["geoparquet"] == {"covering_of": "g"}
    assert back.select("g").schema["g"].metadata["geoparquet"] == meta
    # a null crs: the metadata holds None, not a missing key
    with pytest.warns(GeoParquetWarning):
        null_meta = gbx_geoparquet_read(gpq.spark, built.files["wkb_crs_null"]).schema["g"].metadata["geoparquet"]
    assert "crs" in null_meta and null_meta["crs"] is None and null_meta["orientation"] is None
    # a Parquet file written by Spark: measured (Spark stores the field metadata in its own footer key)
    out = gpq.volume + "/out/meta_parquet"
    df.select("id", "g").write.mode("overwrite").parquet(out)
    kept = gpq.spark.read.parquet(out).schema["g"].metadata.get("geoparquet")
    rec("i7_parquet_keeps_field_metadata", kept == meta, ok=kept is not None, delta_keeps=True)


def test_field_metadata_after_to_crs_names_the_target_and_the_writer_reads_it_back(gpq, rec):
    """Item 7: after to_crs the metadata crs is the target as the caller gave it, and the writer takes the same SRID."""
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_write

    path = fx(gpq, "b_geom_epsg_27700")
    for n, (target, code, srid) in enumerate(((4326, "EPSG:4326", 4326), ("OGC:CRS84", "OGC:CRS84", 4326),
                                              ("EPSG:3857", "EPSG:3857", 3857))):  # fmt: skip
        df = gbx_geoparquet_read(gpq.spark, path, to_crs=target)
        assert df.schema["g"].metadata["geoparquet"]["crs"] == code and simple(df) == f"geometry({srid})"
        table = f"{gpq.catalog}.{gpq.schema}.to_crs_{n}"
        df.write.mode("overwrite").saveAsTable(table)
        out = f"{gpq.volume}/out/to_crs_{n}"
        gbx_geoparquet_write(gpq.spark, table, out, mode="overwrite")
        assert simple(gbx_geoparquet_read(gpq.spark, out)) == f"geometry({srid})", target
        assert simple(gpq.spark.read.parquet(out)) == f"geometry({srid})", target
    rec("i7_to_crs_metadata_round_trip", True)


def test_option_matrix_on_a_file_with_two_geometry_columns(gpq):
    """Item 8: drop_crs_col, drop_bbox, geometry_cols (a name, a list, a tuple, a set) and source_crs."""
    path = gpq.fixtures + "/extra/two_geoms.parquet"
    full = gbx_geoparquet_read(gpq.spark, path)
    assert full.columns == ["id", "geom", "geom_srid_proj", "centroid", "bbox"]
    assert simple(full, "geom") == "geometry(27700)" and simple(full, "centroid") == "geometry(4326)"
    assert gbx_geoparquet_read(gpq.spark, path, drop_crs_col=True).columns == ["id", "geom", "centroid", "bbox"]
    assert gbx_geoparquet_read(gpq.spark, path, drop_bbox=True).columns == ["id", "geom", "geom_srid_proj", "centroid"]
    for cols in ("geom", ["geom"], ("geom",), {"geom"}):
        df = gbx_geoparquet_read(gpq.spark, path, geometry_cols=cols)
        assert simple(df, "geom") == "geometry(27700)" and simple(df, "centroid") == "binary", cols
    df = gbx_geoparquet_read(gpq.spark, path, geometry_cols=["centroid"])
    assert simple(df, "centroid") == "geometry(4326)" and simple(df, "geom") == "binary"
    with pytest.raises(GeoParquetError, match=r"nope.*Fix:"):
        gbx_geoparquet_read(gpq.spark, path, geometry_cols="nope")


def test_source_crs_as_text_int_and_dict(gpq):
    """Item 8: source_crs fills in an empty crs as text, as an int SRID and as a dict by column; a dict that names no
    geometry column is refused."""
    path = fx(gpq, "b_geom_crs_empty")
    want = _want_hex(gpq, "b_geom_crs_empty", 27700)
    for value in ("EPSG:27700", 27700, {"g": "EPSG:27700"}, {"g": 27700}):
        df = gbx_geoparquet_read(gpq.spark, path, source_crs=value)
        assert simple(df) == "geometry(27700)", value
        assert [r[0] for r in df.selectExpr("hex(st_asbinary(g))").orderBy("id").collect()] == want, value
    with pytest.raises(GeoParquetError, match=r"source_crs names nope.*Fix:"):
        gbx_geoparquet_read(gpq.spark, path, source_crs={"nope": "EPSG:27700"})
    df = reader(gpq.spark).option("sourceCrs", '{"g": "EPSG:27700"}').load(path)  # the .option() form of the dict
    assert simple(df) == "geometry(27700)"


def test_srid0_text_is_restored_from_a_file_spark_wrote(gpq, rec):
    """Item 9: a GEOMETRY(0) column Spark wrote keeps its CRS text in Spark's row metadata; the reader restores
    ``g_srid_proj`` from it, and a to_crs on it transforms from that CRS."""
    with pytest.warns(GeoParquetWarning):
        src = gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/extra/gpq20_lcc.parquet")
    text = src.select("g_srid_proj").first()[0]
    out = gpq.volume + "/out/spark_srid0"
    src.select("id", "g").write.mode("overwrite").parquet(out)  # only g: its field metadata carries the text
    facts = footer_facts(out)
    rec("i9_spark_wrote_srid0", {"logical": logical_types(out).get("g"), "row_metadata": facts.row_metadata is not None,
                                 "has_geo_key": "geo" in facts.kv})  # fmt: skip
    with pytest.warns(GeoParquetWarning):
        back = gbx_geoparquet_read(gpq.spark, out)
    assert simple(back) == "geometry(0)" and "g_srid_proj" in back.columns
    assert crs_equal(back.select("g_srid_proj").first()[0], text)
    moved = gbx_geoparquet_read(gpq.spark, out, to_crs=4326)
    point = shapely.from_wkb(wkb_rows(moved)[0])  # row 1 is the point; st_x refuses the line and the polygon rows
    assert point.x == pytest.approx(-95.0, abs=1e-6) and point.y == pytest.approx(39.0, abs=1e-6)
    assert simple(moved) == "geometry(4326)" and "g_srid_proj" not in moved.columns


def test_odd_column_names_with_every_option(gpq):
    """Item 10: a geometry column named ``geo m`x``, an attribute ``a.b`` and a covering ``b box`` through every option."""
    path = gpq.fixtures + "/extra/odd_names.parquet"
    g = "geo m`x"
    df = gbx_geoparquet_read(gpq.spark, path)
    assert df.columns == ["id", "a.b", g, f"{g}_srid_proj", "b box"] and simple(df, g) == "geometry(27700)"
    assert df.count() == 2 and df.where(f"`{g.replace('`', '``')}` IS NULL").count() == 1
    assert gbx_geoparquet_read(gpq.spark, path, drop_crs_col=True).columns == ["id", "a.b", g, "b box"]
    assert gbx_geoparquet_read(gpq.spark, path, drop_bbox=True).columns == ["id", "a.b", g, f"{g}_srid_proj"]
    assert simple(gbx_geoparquet_read(gpq.spark, path, geometry_cols=g), g) == "geometry(27700)"
    assert simple(gbx_geoparquet_read(gpq.spark, path, geometry_cols=[g]), g) == "geometry(27700)"
    moved = gbx_geoparquet_read(gpq.spark, path, to_crs=4326)
    assert simple(moved, g) == "geometry(4326)" and moved.columns == ["id", "a.b", g, "b box"]
    row = moved.where("id = 1").select("`b box`").first()[0]
    x = moved.where("id = 1").selectExpr(f"st_xmin(`{g.replace('`', '``')}`)").first()[0]
    assert row["xmin"] == pytest.approx(x)  # the covering named `b box` was recomputed in the new CRS
    again = reader(gpq.spark).option("geometryCols", g).option("dropCrsCol", "true").load(path)
    assert again.columns == ["id", "a.b", g, "b box"]


def test_empty_geometry_has_a_null_bound(gpq, rec):
    """Item 16: ``st_xmin`` of an EMPTY geometry is NULL on this runtime; the recomputed covering relies on it."""
    probes = {}
    for w in ("POINT EMPTY", "POLYGON EMPTY", "LINESTRING EMPTY", "MULTIPOLYGON EMPTY"):
        row = gpq.spark.sql(f"SELECT st_xmin(g) IS NULL AS n, st_isempty(g) AS e FROM (SELECT st_geomfromwkt('{w}', 4326) AS g)").first()
        probes[w] = (row.n, row.e)
    rec("i16_empty_bound_is_null", probes, ok=all(n and e for n, e in probes.values()))
    assert all(n and e for n, e in probes.values()), probes


def test_z_values_and_ewkb_in_a_1x_file(gpq, rec):
    """Z coordinates in ISO WKB read through. EWKB (PostGIS extended WKB, with an SRID flag) in a 1.x file is not
    GeoParquet: the product's WKB parser refuses it with WKB_PARSE_ERROR when a row is read (measured on DBR 18, DBR 19
    and Serverless environment 6), and GeoBrix does not convert it. The evaluator with validate=True is where the file
    is caught before a job reads it."""
    z = gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/extra/gpq11_wkb_z.parquet")
    assert z.selectExpr("st_astext(g)").orderBy("id").first()[0].startswith("POINT Z")
    path = gpq.fixtures + "/extra/gpq11_ewkb_27700.parquet"
    e = gbx_geoparquet_read(gpq.spark, path)
    assert simple(e) == "geometry(27700)"  # the plan reads footers only: the bytes are parsed when a row is read
    with pytest.raises(Exception) as refused:
        e.selectExpr("st_astext(g)").collect()
    rec("r16_ewkb", {"class": type(refused.value).__name__, "condition": condition_of(refused.value)})
    assert condition_of(refused.value) == "WKB_PARSE_ERROR", str(refused.value)[:300]
    found = gbx_geoparquet_evaluate(gpq.spark, path, validate=True).collect()
    validity = [r for r in found if r["check"] == "validity"]
    rec("r16_ewkb_evaluate", [(r["severity"], r["message"]) for r in validity])
    assert [r["severity"] for r in validity] == ["error"] and "WKB_PARSE_ERROR" in validity[0]["message"]


@pytest.mark.smoke
def test_smoke_what_the_docs_say_about_functions(gpq, rec):
    """Item 24 (DBR 17.3): ``st_centroid`` and ``st_pointonsurface`` exist on this runtime."""
    found = {}
    for fn in ("st_centroid", "st_pointonsurface"):
        try:
            gpq.spark.sql(f"SELECT {fn}(st_geomfromwkt('POLYGON ((0 0, 2 0, 2 2, 0 0))', 4326))").collect()
            found[fn] = True
        except Exception as err:  # the answer is "no such function", which is the measurement
            found[fn] = f"{type(err).__name__}: {condition_of(err)}"
    rec("h24_functions", found, ok=found["st_centroid"] is True)
    assert found["st_centroid"] is True, found
