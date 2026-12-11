"""The vector readers and writers on a native session, and ``vectorx.helpers.fix_srid``.

Needs PySpark 4.2 with ``spark.sql.geospatial.enabled=true`` (the ``native_spark`` fixture): it skips on PySpark 4.0 and
runs with ``gbx:test:pyrx --spatial-types``. A Python data source declares ``GEOMETRY(<srid>)`` for a layer, and Parquet
stores that column; the writers take a GEOMETRY / GEOGRAPHY column and write what a WKB column writes.

Local OSS PySpark 4.2 knows few SRIDs in a Python worker (4326 and 3857 among them; an ESRI code or EPSG:27700 is
refused), so these tests use those two. ESRI codes and BNG are Databricks runs.
"""

import inspect
import os

import pytest

pytest.importorskip("shapely")
pyogrio = pytest.importorskip("pyogrio")
_types = pytest.importorskip("pyspark.sql.types")
if not hasattr(_types, "GeometryType"):
    pytest.skip("PySpark has no GEOMETRY type (needs 4.2)", allow_module_level=True)

import numpy as np  # noqa: E402
import shapely  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from databricks.labs.gbx import _api, manager  # noqa: E402
from databricks.labs.gbx.ds import vector as V  # noqa: E402
from databricks.labs.gbx.vectorx import helpers  # noqa: E402

pytestmark = pytest.mark.spatial_types

POINTS = [
    shapely.Point(11.0, 42.0),
    shapely.Point(12.5, 43.5),
    shapely.Point(13.0, 44.0),
]


def _flip(session, mode):
    """``session`` in ``mode``, its data sources registered again (what ``manager.register`` does when the mode changes)."""
    if _api.geometry_mode(session) != mode or not _api.mode_sources(session):
        _api.set_geometry_mode(session, mode)
        manager.register_sources(session)
    return session


@pytest.fixture(scope="module")
def _session(native_spark):
    """One session for the module: OSS PySpark refuses to register a data source again in a session cloned from one that
    has used it, so the mode is changed in this session (registering again in it is allowed).
    """
    s = native_spark.newSession()
    s.conf.set("spark.sql.geospatial.enabled", "true")
    return s


@pytest.fixture()
def spark(_session):
    """The module session in the default (wkb) mode, the data sources registered."""
    return _flip(_session, "wkb")


@pytest.fixture()
def native(_session):
    """The module session in native mode, the data sources registered."""
    return _flip(_session, "native")


def _write_layer(path, driver, crs="EPSG:4326", geoms=POINTS):
    """A small layer: ``name`` (text) and ``n`` (integer) over the points, written by pyogrio."""
    pyogrio.raw.write(
        path,
        geometry=np.array([shapely.to_wkb(g) for g in geoms], dtype=object),
        field_data=[
            np.array([f"f{i}" for i in range(len(geoms))], dtype=object),
            np.arange(len(geoms), dtype="int64"),
        ],
        fields=np.array(["name", "n"], dtype=object),
        geometry_type="Point",
        crs=crs,
        driver=driver,
    )
    return path


def _kind(df, col):
    return type(df.schema[col].dataType).__name__


def _geom_col(df):
    return df.schema.fields[2].name


def _rows(df):
    return [r.asDict() for r in df.orderBy("n").collect()]


# ---- the reader: GEOMETRY(<srid>) ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "fmt, driver, name",
    [
        ("gpkg_gbx", "GPKG", "a.gpkg"),
        ("geojson_gbx", "GeoJSON", "a.geojson"),
        ("shapefile_gbx", "ESRI Shapefile", "a.shp"),
    ],
)
def test_the_native_reader_declares_geometry_n_and_drops_the_srid_columns(
    native, tmp_path, fmt, driver, name
):
    path = _write_layer(str(tmp_path / name), driver)
    df = native.read.format(fmt).load(path)
    g = _geom_col(df)
    assert [f.name for f in df.schema.fields] == ["name", "n", g]
    assert _kind(df, g) == "GeometryType" and df.schema[g].dataType.srid == 4326
    wkb = (
        native.read.format(fmt).option("geometry", "wkb").load(path)
    )  # the WKB frame keeps the three columns
    assert [f.name for f in wkb.schema.fields][-3:] == [
        g,
        g + "_srid",
        g + "_srid_proj",
    ]
    assert _kind(wkb, g) == "BinaryType"


def test_the_native_values_are_the_wkb_values_with_the_layers_srid(native, tmp_path):
    path = _write_layer(str(tmp_path / "a.gpkg"), "GPKG")
    df = native.read.format("gpkg_gbx").load(path)
    g = _geom_col(df)
    got = _rows(df)
    want = _rows(native.read.format("gpkg_gbx").option("geometry", "wkb").load(path))
    assert [r["name"] for r in got] == [r["name"] for r in want]
    for a, b in zip(got, want):
        assert bytes(a[g].getBytes()) == bytes(b[g])
        assert a[g].getSrid() == int(b[g + "_srid"]) == 4326


def test_the_native_column_is_geometry_to_the_engine(native, tmp_path):
    df = native.read.format("gpkg_gbx").load(
        _write_layer(str(tmp_path / "a.gpkg"), "GPKG")
    )
    g = _geom_col(df)
    out = df.select(
        F.expr(f"st_srid({g})").alias("s"), F.expr(f"typeof({g})").alias("t")
    ).first()
    assert (out["s"], out["t"]) == (4326, "geometry(4326)")


def test_a_native_read_is_stored_as_geometry_n_with_no_fix(native, tmp_path):
    path = _write_layer(
        str(tmp_path / "a.gpkg"),
        "GPKG",
        crs="EPSG:3857",
        geoms=[shapely.Point(1.0e6, 5.0e6)] * 2,
    )
    df = native.read.format("gpkg_gbx").load(path)
    out = str(tmp_path / "stored")
    df.write.parquet(out)  # a GEOMETRY(ANY) column would be refused here
    back = native.read.parquet(out)
    assert back.schema[_geom_col(back)].dataType.srid == 3857 and back.count() == 2


def test_the_option_overrides_the_session_mode_both_ways(_session, tmp_path):
    path = _write_layer(str(tmp_path / "a.gpkg"), "GPKG")
    s = _flip(_session, "native")
    assert (
        _kind(s.read.format("gpkg_gbx").option("geometry", "WKB").load(path), "geom")
        == "BinaryType"
    )
    assert _kind(s.read.format("gpkg_gbx").load(path), "geom") == "GeometryType"
    s = _flip(_session, "wkb")
    assert (
        _kind(s.read.format("gpkg_gbx").option("geometry", "native").load(path), "geom")
        == "GeometryType"
    )
    assert _kind(s.read.format("gpkg_gbx").load(path), "geom") == "BinaryType"


def test_a_bad_option_is_refused_with_a_fix(spark, tmp_path):
    path = _write_layer(str(tmp_path / "a.gpkg"), "GPKG")
    with pytest.raises(Exception, match=r"must be 'wkb' or 'native'.*Fix: pass"):
        spark.read.format("gpkg_gbx").option("geometry", "geojson").load(path).schema


def test_the_named_readers_all_follow_the_mode(native, tmp_path):
    layers = {
        "geojson_gbx": _write_layer(str(tmp_path / "a.geojson"), "GeoJSON"),
        "shapefile_gbx": _write_layer(str(tmp_path / "a.shp"), "ESRI Shapefile"),
        "gpkg_gbx": _write_layer(str(tmp_path / "a.gpkg"), "GPKG"),
    }
    for fmt, path in layers.items():
        df = native.read.format(fmt).load(path)
        assert _kind(df, _geom_col(df)) == "GeometryType", fmt
    # vector_gbx with a driver name, and the GeoJSONL reader over a directory of shards
    df = (
        native.read.format("vector_gbx")
        .option("driverName", "GPKG")
        .load(layers["gpkg_gbx"])
    )
    assert _kind(df, _geom_col(df)) == "GeometryType"
    d = tmp_path / "shards"
    d.mkdir()
    (d / "p.geojsonl").write_text(
        '{"type":"Feature","properties":{"n":0},"geometry":{"type":"Point","coordinates":[1,2]}}\n'
    )
    df = native.read.format("geojsonl_gbx").load(str(d))
    assert _kind(df, df.schema.fields[-1].name) == "GeometryType" and df.count() == 1


def test_changing_the_mode_of_a_session_registers_the_readers_again(_session, tmp_path):
    spark = _flip(_session, "wkb")
    path = _write_layer(str(tmp_path / "a.gpkg"), "GPKG")
    assert _kind(spark.read.format("gpkg_gbx").load(path), "geom") == "BinaryType"
    manager.register(
        spark, only=["gbx_st_crs"], geometry="native"
    )  # a function only: the readers follow the mode
    assert _kind(spark.read.format("gpkg_gbx").load(path), "geom") == "GeometryType"
    manager.register(spark, only=["gbx_st_crs"], geometry="wkb")
    assert _kind(spark.read.format("gpkg_gbx").load(path), "geom") == "BinaryType"


def test_a_layer_with_no_crs_is_geometry_0_like_the_wkb_srid_0(native, tmp_path):
    df = native.read.format("gpkg_gbx").load(
        _write_layer(str(tmp_path / "a.gpkg"), "GPKG", crs=None)
    )
    assert df.schema[_geom_col(df)].dataType.srid == 0 and df.count() == 3


def test_a_crs_with_no_integer_srid_is_refused_with_the_fix(native, tmp_path):
    custom = "+proj=laea +lat_0=52 +lon_0=10 +x_0=4321000 +y_0=3210000 +ellps=GRS80 +units=m +no_defs"
    path = _write_layer(str(tmp_path / "a.gpkg"), "GPKG", crs=custom)
    with pytest.raises(
        Exception,
        match=r"no integer SRID.*Fix: read with \.option\(\"geometry\", \"wkb\"\)",
    ):
        native.read.format("gpkg_gbx").load(path).schema
    assert (
        native.read.format("gpkg_gbx").option("geometry", "wkb").load(path).count() == 3
    )  # the WKB read keeps it


def test_an_srid_the_runtime_does_not_know_is_refused_with_the_fix():
    with pytest.raises(
        ValueError, match=r"no native GEOMETRY for SRID 999999.*Fix: read with"
    ):
        V._native_geometry_type(999999)


def test_esri_and_epsg_codes_are_native_srids():
    assert V._native_srid_of("ESRI:54009") == 54009
    assert V._native_srid_of("ESRI:102100") == 102100
    assert V._native_srid_of("EPSG:27700") == 27700
    assert V._native_srid_of(None) == 0
    with pytest.raises(ValueError, match="no integer SRID"):
        V._native_srid_of("+proj=laea +lat_0=52 +lon_0=10 +ellps=GRS80 +units=m")


def test_wkt_text_has_no_native_form(native, tmp_path):
    path = _write_layer(str(tmp_path / "a.gpkg"), "GPKG")
    with pytest.raises(Exception, match=r"asWKB=false gives WKT.*Fix: drop asWKB"):
        native.read.format("gpkg_gbx").option("asWKB", "false").load(path).schema


def test_files_of_two_srids_in_one_read_are_refused(native, tmp_path):
    d = tmp_path / "many"
    d.mkdir()
    _write_layer(str(d / "a.gpkg"), "GPKG", crs="EPSG:4326")
    _write_layer(
        str(d / "b.gpkg"),
        "GPKG",
        crs="EPSG:3857",
        geoms=[shapely.Point(1.0e6, 5.0e6)] * 3,
    )
    df = native.read.format("gpkg_gbx").load(str(d))
    with pytest.raises(
        Exception,
        match=r"has SRID 3857, and the read is declared GEOMETRY\(4326\).*Fix: read the files",
    ):
        df.collect()


def test_a_filter_with_no_match_gives_an_empty_native_frame(native, tmp_path):
    path = _write_layer(str(tmp_path / "a.gpkg"), "GPKG")
    df = native.read.format("gpkg_gbx").option("where", "n > 100").load(path)
    assert df.count() == 0 and df.schema[_geom_col(df)].dataType.srid == 4326


def test_a_null_geometry_is_a_null_value(native, tmp_path):
    p = tmp_path / "n.geojson"
    p.write_text(
        '{"type":"FeatureCollection","features":['
        '{"type":"Feature","properties":{"n":0},"geometry":{"type":"Point","coordinates":[1,2]}},'
        '{"type":"Feature","properties":{"n":1},"geometry":null}]}'
    )
    df = native.read.format("geojson_gbx").load(str(p))
    g = df.schema.fields[-1].name
    rows = _rows(df)
    assert rows[0][g].getSrid() == 4326 and rows[1][g] is None


def test_the_batch_has_the_shape_a_python_data_source_must_return(
    tmp_path, monkeypatch
):
    import pyarrow as pa

    path = _write_layer(str(tmp_path / "a.gpkg"), "GPKG")
    parsed = []
    real = shapely.from_wkb
    monkeypatch.setattr(
        shapely, "from_wkb", lambda *a, **k: parsed.append(1) or real(*a, **k)
    )
    reader = V.VectorGbxReader(
        {"path": path, "driverName": "GPKG", "geometry": "native"}
    )
    batch = next(iter(reader.read(reader.partitions()[0])))
    st = batch.schema.field(len(batch.schema) - 1).type
    assert pa.types.is_struct(st) and len(batch) == 3
    assert [(f.name, f.nullable) for f in st] == [("srid", False), ("wkb", False)]
    assert st.field("wkb").metadata == {b"geometry": b"true", b"srid": b"4326"}
    assert not parsed  # the WKB is sliced into the struct, never parsed


# ---- the writers: a GEOMETRY / GEOGRAPHY column -------------------------------------------------------------------


def _layer(path):
    meta, _fids, geom, fields = pyogrio.raw.read(path)
    return (
        meta["crs"],
        [bytes(g) if g is not None else None for g in geom],
        {
            n: [x.item() if hasattr(x, "item") else x for x in col]
            for n, col in zip(meta["fields"], fields)
        },
    )


def _native_frame(spark, srid=4326, geog=False, geoms=POINTS, name="geom_0"):
    """name, n and a native column over ``geoms``: GEOMETRY(srid) (a literal SRID), or GEOGRAPHY."""
    df = spark.createDataFrame(
        [(f"f{i}", i, bytearray(shapely.to_wkb(g))) for i, g in enumerate(geoms)],
        "name string, n int, w binary",
    )
    expr = "st_geogfromwkb(w)" if geog else f"st_setsrid(st_geomfromwkb(w), {srid})"
    return df.select("name", "n", F.expr(expr).alias(name))


def _wkb_frame(spark, srid="4326", geoms=POINTS):
    return spark.createDataFrame(
        [
            (f"f{i}", i, bytearray(shapely.to_wkb(g)), srid, "")
            for i, g in enumerate(geoms)
        ],
        "name string, n int, geom_0 binary, geom_0_srid string, geom_0_srid_proj string",
    )


@pytest.mark.parametrize(
    "fmt, name",
    [
        ("gpkg_gbx", "o.gpkg"),
        ("geojson_gbx", "o.geojson"),
        ("shapefile_gbx", "o.shp"),
        ("file_gdb_gbx", "o.gdb"),
    ],
)
def test_a_geometry_column_writes_the_layer_a_wkb_column_writes(
    spark, tmp_path, fmt, name
):
    if fmt == "file_gdb_gbx" and "OpenFileGDB" not in pyogrio.list_drivers("w"):
        pytest.skip("this GDAL cannot write OpenFileGDB")
    a, b = str(tmp_path / "wkb" / name), str(tmp_path / "native" / name)
    _wkb_frame(spark).coalesce(1).write.format(fmt).mode("overwrite").save(a)
    frame = _native_frame(spark)
    assert _kind(frame, "geom_0") == "GeometryType"
    frame.coalesce(1).write.format(fmt).mode("overwrite").save(b)
    assert _layer(b) == _layer(a)
    assert _layer(b)[0] == "EPSG:4326"


def test_a_geojson_file_from_a_geometry_column_is_byte_equal(spark, tmp_path):
    a, b = str(tmp_path / "w" / "o.geojson"), str(tmp_path / "n" / "o.geojson")
    _wkb_frame(spark).coalesce(1).write.format("geojson_gbx").mode("overwrite").save(a)
    _native_frame(spark).coalesce(1).write.format("geojson_gbx").mode("overwrite").save(
        b
    )
    assert open(a, "rb").read() == open(b, "rb").read()


def test_a_geojsonl_directory_from_a_geometry_column_has_the_same_lines(
    spark, tmp_path
):
    a, b = str(tmp_path / "w"), str(tmp_path / "n")
    _wkb_frame(spark).coalesce(1).write.format("geojsonl_gbx").mode("overwrite").save(a)
    _native_frame(spark).coalesce(1).write.format("geojsonl_gbx").mode(
        "overwrite"
    ).save(b)

    def lines(d):
        return [
            ln
            for f in sorted(os.listdir(d))
            if f.endswith(".geojsonl")
            for ln in open(os.path.join(d, f)).read().splitlines()
        ]

    assert lines(a) and lines(a) == lines(b)


def test_a_geometry_column_of_another_srid_names_that_crs(spark, tmp_path):
    out = str(tmp_path / "o.gpkg")
    _native_frame(
        spark, srid=3857, geoms=[shapely.Point(1.0e6, 5.0e6)], name="shape"
    ).write.format("gpkg_gbx").mode("overwrite").save(out)
    assert _layer(out)[0] == "EPSG:3857"


def test_a_geography_column_is_written_as_4326(spark, tmp_path):
    out = str(tmp_path / "o.gpkg")
    frame = _native_frame(spark, geog=True)
    assert _kind(frame, "geom_0") == "GeographyType"
    frame.coalesce(1).write.format("gpkg_gbx").mode("overwrite").save(out)
    assert _layer(out)[0] == "EPSG:4326"


def test_the_geometry_any_result_of_a_function_is_written_with_its_srid(
    native, tmp_path
):
    # a native session's function result is GEOMETRY(ANY): the writer reads the SRID of each value, so no fix_srid
    manager.register(native, only=["gbx_st_makevalid"], geometry="native")
    valid = _native_frame(native).select(
        "name", "n", F.expr("gbx_st_makevalid(geom_0)").alias("geom_0")
    )
    assert valid.schema["geom_0"].dataType.srid == -1
    out = str(tmp_path / "o.gpkg")
    valid.coalesce(1).write.format("gpkg_gbx").mode("overwrite").save(out)
    assert _layer(out)[0] == "EPSG:4326"


def test_mixed_srids_in_a_geometry_column_are_refused_with_a_fix(spark, tmp_path):
    w = [shapely.to_wkb(p).hex() for p in POINTS]
    df = spark.sql(
        f"SELECT 'a' AS name, 0 AS n, st_setsrid(st_geomfromwkb(X'{w[0]}'), 4326) AS geom_0 "
        f"UNION ALL SELECT 'b', 1, st_setsrid(st_geomfromwkb(X'{w[1]}'), 3857)"
    )
    with pytest.raises(
        Exception, match=r"more than one SRID \(3857, 4326\).*Fix: st_transform"
    ):
        df.coalesce(1).write.format("gpkg_gbx").mode("overwrite").save(
            str(tmp_path / "o.gpkg")
        )


def test_a_read_then_a_write_round_trips_a_native_layer(native, tmp_path):
    src = _write_layer(
        str(tmp_path / "a.gpkg"),
        "GPKG",
        crs="EPSG:3857",
        geoms=[shapely.Point(1.0e6, 5.0e6), shapely.Point(1.1e6, 5.1e6)],
    )
    out = str(tmp_path / "b.gpkg")
    native.read.format("gpkg_gbx").load(src).coalesce(1).write.format("gpkg_gbx").mode(
        "overwrite"
    ).save(out)
    assert _layer(out) == _layer(src)


# ---- fix_srid -----------------------------------------------------------------------------------------------------


def _srid_any(spark, srids, nulls=0):
    """A GEOMETRY(ANY) column holding ``srids`` (and ``nulls`` NULL rows): the SRID is not a literal in the plan."""
    rows = [(i, s) for i, s in enumerate(srids)] + [
        (100 + k, None) for k in range(nulls)
    ]
    df = spark.createDataFrame(rows, "id int, s int")
    w = shapely.to_wkb(POINTS[0]).hex()
    return df.select(
        "id",
        F.expr(
            f"CASE WHEN s IS NULL THEN CAST(NULL AS GEOMETRY(ANY)) ELSE st_setsrid(st_geomfromwkb(X'{w}'), s) END"
        ).alias("g"),
    )


def test_fix_srid_one_srid_gives_a_storable_geometry_n(spark, tmp_path):
    any_df = _srid_any(spark, [4326, 4326])
    assert (
        any_df.schema["g"].dataType.srid == -1
    )  # a non-literal SRID: GEOMETRY(ANY), which Parquet refuses
    with pytest.raises(Exception):
        any_df.write.parquet(str(tmp_path / "refused"))
    fixed = helpers.fix_srid(any_df, "g")
    assert fixed.schema["g"].dataType.srid == 4326
    fixed.write.parquet(str(tmp_path / "stored"))
    back = spark.read.parquet(str(tmp_path / "stored"))
    assert back.schema["g"].dataType.srid == 4326 and back.count() == 2


def test_fix_srid_keeps_every_other_column_and_a_null_row(spark):
    df = _srid_any(spark, [4326, 4326, 4326], nulls=1)
    fixed = helpers.fix_srid(df, "g")
    assert fixed.columns == df.columns and fixed.schema["g"].dataType.srid == 4326
    assert [r["id"] for r in fixed.orderBy("id").collect()] == [0, 1, 2, 100]
    assert fixed.where("id = 100").first()["g"] is None


def test_fix_srid_mixed_srids_are_refused_naming_them(spark):
    with pytest.raises(
        ValueError,
        match=r"more than one SRID \(3857, 4326, 27700\).*Fix: st_transform\(g, <n>\)",
    ):
        helpers.fix_srid(_srid_any(spark, [4326, 3857, 4326, 27700]), "g")


def test_fix_srid_all_null_is_refused_with_a_fix(spark):
    with pytest.raises(
        ValueError,
        match=r"every row is NULL.*Fix: set one yourself with st_setsrid\(g, <n>\)",
    ):
        helpers.fix_srid(_srid_any(spark, [], nulls=2), "g")


def test_fix_srid_srid_zero_is_refused_with_a_fix(spark):
    with pytest.raises(
        ValueError, match=r"SRID 0.*Fix: set the one you know with st_setsrid\(g, <n>\)"
    ):
        helpers.fix_srid(_srid_any(spark, [0, 0]), "g")


def test_fix_srid_a_geometry_0_column_is_refused_like_a_column_of_srid_0(spark):
    """A layer with no CRS reads as GEOMETRY(0): a fixed type, but one with no CRS to store. It is refused, not passed through."""
    w = shapely.to_wkb(POINTS[0]).hex()
    df = spark.sql(f"SELECT st_setsrid(st_geomfromwkb(X'{w}'), 0) AS g")
    assert df.schema["g"].dataType.srid == 0
    with pytest.raises(
        ValueError,
        match=r"GEOMETRY\(0\).*SRID 0.*Fix: set the one you know with st_setsrid\(g, <n>\)",
    ):
        helpers.fix_srid(df, "g")
    # the Fix works: a GEOMETRY(<n>) is stored as it is
    fixed = spark.sql(f"SELECT st_setsrid(st_geomfromwkb(X'{w}'), 3857) AS g")
    assert helpers.fix_srid(fixed, "g") is fixed


def test_fix_srid_a_fixed_column_is_returned_as_it_is(spark):
    w = shapely.to_wkb(POINTS[0]).hex()
    df = spark.sql(f"SELECT st_setsrid(st_geomfromwkb(X'{w}'), 3857) AS g")
    assert df.schema["g"].dataType.srid == 3857
    assert helpers.fix_srid(df, "g") is df


def test_fix_srid_refuses_a_missing_or_non_geometry_column(spark):
    df = spark.sql("SELECT 1 AS id, X'00' AS b")
    with pytest.raises(ValueError, match=r"'nope' is not a column.*Fix: pass the name"):
        helpers.fix_srid(df, "nope")
    with pytest.raises(
        ValueError,
        match=r"column 'b' is binary, not a GEOMETRY.*Fix: pass a native GEOMETRY",
    ):
        helpers.fix_srid(df, "b")


def test_fix_srid_takes_a_column_name_with_a_dot_and_a_backtick(spark):
    w = shapely.to_wkb(POINTS[0]).hex()
    df = spark.createDataFrame([(4326,)], "s int").select(
        F.expr(f"st_setsrid(st_geomfromwkb(X'{w}'), s)").alias("a.b`c")
    )
    assert helpers.fix_srid(df, "a.b`c").schema["a.b`c"].dataType.srid == 4326


@pytest.mark.parametrize("srids, ok", [([4326, 4326], True), ([4326, 3857], False)])
def test_fix_srid_reads_the_srid_in_one_job_even_when_it_refuses(spark, srids, ok):
    # one pass over the frame: a single job, and the SRIDs a refusal names come out of the same aggregate
    sc = spark.sparkContext
    df = _srid_any(spark, srids)
    group = f"fixsrid-{ok}"
    aqe = spark.conf.get("spark.sql.adaptive.enabled")
    spark.conf.set(
        "spark.sql.adaptive.enabled", "false"
    )  # adaptive execution runs each shuffle stage as its own job
    sc.setJobGroup(group, "fix_srid one pass")
    try:
        if ok:
            helpers.fix_srid(df, "g")
        else:
            with pytest.raises(ValueError, match=r"more than one SRID \(3857, 4326\)"):
                helpers.fix_srid(df, "g")
        assert len(sc.statusTracker().getJobIdsForGroup(group)) == 1
    finally:
        sc.setLocalProperty("spark.jobGroup.id", None)
        spark.conf.set("spark.sql.adaptive.enabled", aqe)


def test_fix_srid_runs_one_aggregate_and_names_no_forbidden_api():
    src = inspect.getsource(helpers.fix_srid).replace(helpers.fix_srid.__doc__, "")
    for forbidden in ("sparkContext", ".rdd", "_jvm", "conf.set", "._sc", "_jsc"):
        assert forbidden not in src, forbidden
    assert src.count(".first()") == 1  # the one aggregate


def test_fix_srid_stores_the_native_output_of_a_function(native, tmp_path):
    # the use of it: a function result is GEOMETRY(ANY); fix_srid makes it storable
    manager.register(native, only=["gbx_st_makevalid"], geometry="native")
    valid = _native_frame(native).select(
        "name", F.expr("gbx_st_makevalid(geom_0)").alias("geom_0")
    )
    assert valid.schema["geom_0"].dataType.srid == -1
    with pytest.raises(Exception):
        valid.write.parquet(str(tmp_path / "refused"))
    helpers.fix_srid(valid, "geom_0").write.parquet(str(tmp_path / "stored"))
    back = native.read.parquet(str(tmp_path / "stored"))
    assert back.schema["geom_0"].dataType.srid == 4326 and back.count() == 3
