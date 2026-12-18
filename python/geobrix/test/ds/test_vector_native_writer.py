"""The vector writers take a native geometry column: its SRID is the value's, and what they write is what a WKB column
with its ``<g>_srid`` column writes.

The column arrives as GEOMETRY / GEOGRAPHY (PySpark 4.2, see ``spatial_types/test_vector_native.py``) or as the struct
``{srid, wkb}`` a native value has in an Arrow batch. The struct form runs on any PySpark, so these tests need no native
type: each writer is written twice, from the WKB frame and from the struct frame, and the two layers are equal.
"""

import os

import pytest
from pyspark.sql.types import (
    BinaryType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
from shapely import LineString, Point, Polygon, to_wkb

from databricks.labs.gbx.ds import vector as V

STRUCT = StructType(
    [StructField("srid", IntegerType(), False), StructField("wkb", BinaryType(), True)]
)


def _geoms():
    return [
        Point(11.0, 42.0),
        Point(12.5, 43.5),
        Point(13.0, 44.0),
        Point(14.0, 45.0),
    ]


def _wkb_frame(spark, srid="4326", geoms=None):
    geoms = geoms or _geoms()
    rows = [(f"n{i}", i, bytearray(to_wkb(g)), srid, "") for i, g in enumerate(geoms)]
    return spark.createDataFrame(
        rows,
        schema="name string, pop int, geom_0 binary, geom_0_srid string, geom_0_srid_proj string",
    )


def _struct_frame(spark, srid=4326, geoms=None, name="geom_0"):
    geoms = geoms or _geoms()
    rows = [(f"n{i}", i, (srid, bytes(to_wkb(g)))) for i, g in enumerate(geoms)]
    schema = StructType(
        [
            StructField("name", StringType(), True),
            StructField("pop", IntegerType(), True),
            StructField(name, STRUCT, True),
        ]
    )
    return spark.createDataFrame(rows, schema)


def _layer(path):
    """(CRS, WKB of each feature, attribute columns) of the first layer of a vector file."""
    import pyogrio

    meta, _fids, geom, fields = pyogrio.raw.read(path)
    return (
        meta["crs"],
        [bytes(g) if g is not None else None for g in geom],
        {
            n: [x.item() if hasattr(x, "item") else x for x in col]
            for n, col in zip(meta["fields"], fields)
        },
    )


@pytest.fixture(scope="module", autouse=True)
def _sources(spark):
    from databricks.labs.gbx import manager

    manager.register_sources(spark)


# ---- the same layer from a WKB column and from a native one, per writer -------------------------------------------


@pytest.mark.parametrize(
    "fmt, name",
    [
        ("gpkg_gbx", "out.gpkg"),
        ("geojson_gbx", "out.geojson"),
        ("shapefile_gbx", "out.shp"),
    ],
)
def test_a_native_column_writes_the_layer_a_wkb_column_writes(
    spark, tmp_path, fmt, name
):
    a, b = str(tmp_path / "wkb" / name), str(tmp_path / "native" / name)
    _wkb_frame(spark).coalesce(1).write.format(fmt).mode("overwrite").save(a)
    _struct_frame(spark).coalesce(1).write.format(fmt).mode("overwrite").save(b)
    assert _layer(b) == _layer(a)
    assert _layer(b)[0] == "EPSG:4326"


def test_a_native_geojson_file_is_byte_equal_to_the_wkb_one(spark, tmp_path):
    a, b = str(tmp_path / "wkb" / "o.geojson"), str(tmp_path / "native" / "o.geojson")
    _wkb_frame(spark).coalesce(1).write.format("geojson_gbx").mode("overwrite").save(a)
    _struct_frame(spark).coalesce(1).write.format("geojson_gbx").mode("overwrite").save(
        b
    )
    assert open(a, "rb").read() == open(b, "rb").read()


def test_a_native_geojsonl_directory_has_the_lines_a_wkb_one_has(spark, tmp_path):
    a, b = str(tmp_path / "wkb"), str(tmp_path / "native")
    _wkb_frame(spark).coalesce(1).write.format("geojsonl_gbx").mode("overwrite").save(a)
    _struct_frame(spark).coalesce(1).write.format("geojsonl_gbx").mode(
        "overwrite"
    ).save(b)

    def lines(d):
        out = []
        for f in sorted(os.listdir(d)):
            if f.endswith(".geojsonl"):
                out += open(os.path.join(d, f)).read().splitlines()
        return out

    assert lines(a) and lines(b) == lines(a)


def test_a_native_column_writes_the_same_file_gdb_layer(spark, tmp_path):
    pyogrio = pytest.importorskip("pyogrio")
    if "OpenFileGDB" not in pyogrio.list_drivers("w"):
        pytest.skip("this GDAL cannot write OpenFileGDB")
    a, b = str(tmp_path / "wkb.gdb"), str(tmp_path / "native.gdb")
    _wkb_frame(spark).coalesce(1).write.format("file_gdb_gbx").mode("overwrite").save(a)
    _struct_frame(spark).coalesce(1).write.format("file_gdb_gbx").mode(
        "overwrite"
    ).save(b)
    assert _layer(b) == _layer(a)


def test_the_generic_writer_takes_a_native_column_too(spark, tmp_path):
    a, b = str(tmp_path / "wkb.gpkg"), str(tmp_path / "native.gpkg")
    opts = {"driverName": "GPKG"}
    _wkb_frame(spark).coalesce(1).write.format("vector_gbx").options(**opts).mode(
        "overwrite"
    ).save(a)
    _struct_frame(spark).coalesce(1).write.format("vector_gbx").options(**opts).mode(
        "overwrite"
    ).save(b)
    assert _layer(b) == _layer(a)


def test_a_native_column_of_another_srid_and_name_lands_in_that_crs(spark, tmp_path):
    out = str(tmp_path / "o.gpkg")
    geoms = [Point(500000.0, 4649776.0), Point(500100.0, 4649800.0)]
    _struct_frame(spark, srid=32632, geoms=geoms, name="shape").write.format(
        "gpkg_gbx"
    ).mode("overwrite").save(out)
    crs, geom, _ = _layer(out)
    assert crs == "EPSG:32632" and len(geom) == 2


def test_srid_zero_is_a_layer_with_no_crs(spark, tmp_path):
    out = str(tmp_path / "o.gpkg")
    _struct_frame(spark, srid=0).write.format("gpkg_gbx").mode("overwrite").save(out)
    assert _layer(out)[0] is None


def test_a_null_native_geometry_is_a_null_feature(spark, tmp_path):
    out = str(tmp_path / "o.gpkg")
    rows = [("a", 1, (4326, bytes(to_wkb(Point(1.0, 2.0))))), ("b", 2, None)]
    schema = StructType(
        [
            StructField("name", StringType(), True),
            StructField("pop", IntegerType(), True),
            StructField("geom_0", STRUCT, True),
        ]
    )
    spark.createDataFrame(rows, schema).coalesce(1).write.format("gpkg_gbx").mode(
        "overwrite"
    ).save(out)
    crs, geom, attrs = _layer(out)
    assert crs == "EPSG:4326" and attrs["name"] == ["a", "b"]
    assert geom[0] is not None and geom[1] is None


def test_the_srid_proj_column_still_names_a_crs_for_srid_zero(spark, tmp_path):
    # a native value of SRID 0 plus the `<g>_srid_proj` column of the frame: the same fallback a WKB frame has
    out = str(tmp_path / "o.gpkg")
    rows = [
        (
            "a",
            (0, bytes(to_wkb(Point(1.0, 2.0)))),
            "+proj=longlat +datum=WGS84 +no_defs",
        )
    ]
    schema = StructType(
        [
            StructField("name", StringType(), True),
            StructField("geom_0", STRUCT, True),
            StructField("geom_0_srid_proj", StringType(), True),
        ]
    )
    spark.createDataFrame(rows, schema).write.format("gpkg_gbx").mode("overwrite").save(
        out
    )
    wkb_out = str(tmp_path / "w.gpkg")
    spark.createDataFrame(
        [
            (
                "a",
                bytearray(to_wkb(Point(1.0, 2.0))),
                "0",
                "+proj=longlat +datum=WGS84 +no_defs",
            )
        ],
        "name string, geom_0 binary, geom_0_srid string, geom_0_srid_proj string",
    ).write.format("gpkg_gbx").mode("overwrite").save(wkb_out)
    assert _layer(out) == _layer(wkb_out)


# ---- the refusals ----------------------------------------------------------------------------------------------


def test_mixed_srids_in_one_partition_are_refused_with_a_fix(spark, tmp_path):
    rows = [
        ("a", 1, (4326, bytes(to_wkb(Point(1.0, 2.0))))),
        ("b", 2, (3857, bytes(to_wkb(Point(3.0, 4.0))))),
    ]
    schema = StructType(
        [
            StructField("name", StringType(), True),
            StructField("pop", IntegerType(), True),
            StructField("geom_0", STRUCT, True),
        ]
    )
    df = spark.createDataFrame(rows, schema).coalesce(1)
    with pytest.raises(
        Exception, match=r"more than one SRID \(3857, 4326\).*Fix: st_transform"
    ):
        df.write.format("gpkg_gbx").mode("overwrite").save(str(tmp_path / "o.gpkg"))


def test_mixed_srids_across_partitions_are_refused_at_commit(spark, tmp_path):
    rows = [
        ("a", 1, (4326, bytes(to_wkb(Point(1.0, 2.0))))),
        ("b", 2, (3857, bytes(to_wkb(Point(3.0, 4.0))))),
    ]
    schema = StructType(
        [
            StructField("name", StringType(), True),
            StructField("pop", IntegerType(), True),
            StructField("geom_0", STRUCT, True),
        ]
    )
    df = spark.createDataFrame(rows, schema).repartitionByRange(
        2, "pop"
    )  # one row each
    out = str(tmp_path / "o.gpkg")
    with pytest.raises(Exception, match=r"more than one SRID.*Fix: st_transform"):
        df.write.format("gpkg_gbx").mode("overwrite").save(out)
    assert not os.path.exists(out)  # nothing half-written


def _two_srids_in_two_partitions(spark):
    rows = [
        ("a", 1, (4326, bytes(to_wkb(Point(1.0, 2.0))))),
        ("b", 2, (3857, bytes(to_wkb(Point(3.0, 4.0))))),
    ]
    schema = StructType(
        [
            StructField("name", StringType(), True),
            StructField("pop", IntegerType(), True),
            StructField("geom_0", STRUCT, True),
        ]
    )
    df = spark.createDataFrame(rows, schema).repartitionByRange(2, "pop")
    assert df.rdd.getNumPartitions() == 2
    return df


def test_mixed_srids_across_geojsonl_partitions_are_refused_and_publish_nothing(
    spark, tmp_path
):
    out = str(tmp_path / "o")
    df = _two_srids_in_two_partitions(spark)
    with pytest.raises(
        Exception,
        match=r"geojsonl_gbx: .*more than one SRID \(3857, 4326\).*Fix: st_transform.*vectorx\.helpers\.fix_srid",
    ):
        df.write.format("geojsonl_gbx").mode("overwrite").save(out)
    left = os.listdir(out) if os.path.isdir(out) else []
    assert left == []  # no shard, no _SUCCESS


def test_one_srid_across_geojsonl_partitions_is_written(spark, tmp_path):
    out = str(tmp_path / "o")
    rows = [
        ("a", 1, (3857, bytes(to_wkb(Point(1.0, 2.0))))),
        ("b", 2, (3857, bytes(to_wkb(Point(3.0, 4.0))))),
    ]
    schema = StructType(
        [
            StructField("name", StringType(), True),
            StructField("pop", IntegerType(), True),
            StructField("geom_0", STRUCT, True),
        ]
    )
    spark.createDataFrame(rows, schema).repartitionByRange(2, "pop").write.format(
        "geojsonl_gbx"
    ).mode("overwrite").save(out)
    assert os.path.exists(os.path.join(out, "_SUCCESS"))
    assert len([f for f in os.listdir(out) if f.endswith(".geojsonl")]) == 2


def test_mixed_srids_across_gpkg_partitions_leave_no_scratch(spark, tmp_path):
    out = str(tmp_path / "d" / "o.gpkg")
    with pytest.raises(Exception, match=r"more than one SRID"):
        _two_srids_in_two_partitions(spark).write.format("gpkg_gbx").mode(
            "overwrite"
        ).save(out)
    d = tmp_path / "d"
    assert not (d / "o.gpkg").exists()
    assert not (d / ".gbx_scratch").exists() or not list((d / ".gbx_scratch").iterdir())


def test_mixed_srids_in_one_geojsonl_partition_are_refused(spark, tmp_path):
    rows = [
        ("a", 1, (4326, bytes(to_wkb(Point(1.0, 2.0))))),
        ("b", 2, (3857, bytes(to_wkb(Point(3.0, 4.0))))),
    ]
    schema = StructType(
        [
            StructField("name", StringType(), True),
            StructField("pop", IntegerType(), True),
            StructField("geom_0", STRUCT, True),
        ]
    )
    with pytest.raises(Exception, match=r"more than one SRID"):
        spark.createDataFrame(rows, schema).coalesce(1).write.format(
            "geojsonl_gbx"
        ).mode("overwrite").save(str(tmp_path / "o"))


# ---- the roles of a native frame (no Spark) ---------------------------------------------------------------------


def _schema(*pairs):
    return StructType([StructField(n, t, True) for n, t in pairs])


def test_a_wkb_frame_is_left_as_it_is():
    s = _schema(("name", StringType()), ("g", BinaryType()), ("g_srid", StringType()))
    frame, native = V._writer_frame(s)
    assert frame is s and native is None


def test_a_native_column_becomes_wkb_with_a_srid_text_column():
    s = _schema(("name", StringType()), ("shape", STRUCT))
    frame, native = V._writer_frame(s)
    assert native == "shape"
    assert [(f.name, f.dataType) for f in frame.fields] == [
        ("name", StringType()),
        ("shape", BinaryType()),
        ("shape_srid", StringType()),
    ]
    assert V._writer_col_roles(frame)[:3] == ("shape", "shape_srid", "shape_srid_proj")


def test_a_srid_column_of_the_frame_is_replaced_by_the_values_srids():
    s = _schema(("g", STRUCT), ("g_srid", IntegerType()), ("name", StringType()))
    frame, _ = V._writer_frame(s)
    assert [f.name for f in frame.fields] == ["g", "g_srid", "name"]
    assert frame["g_srid"].dataType == StringType()


@pytest.mark.parametrize(
    "kw, match",
    [
        ({"srid_col": "x"}, r"carries its own SRID.*Fix: drop the sridCol option"),
        (
            {"geom_col": "name"},
            r"is not the native geometry column 'g'.*Fix: pass geomCol='g'",
        ),
    ],
)
def test_a_native_frame_refuses_a_conflicting_option(kw, match):
    s = _schema(("g", STRUCT), ("name", StringType()), ("x", StringType()))
    with pytest.raises(ValueError, match=match):
        V._writer_frame(s, **kw)


def test_two_native_columns_are_refused_with_a_fix():
    s = _schema(("a", STRUCT), ("b", STRUCT))
    with pytest.raises(
        ValueError, match=r"2 native geometry columns \(a, b\).*Fix: keep one"
    ):
        V._writer_frame(s)


def test_a_struct_that_is_not_a_native_value_is_an_attribute():
    other = StructType(
        [StructField("srid", IntegerType()), StructField("code", StringType())]
    )
    s = _schema(("g", BinaryType()), ("g_srid", StringType()), ("meta", other))
    frame, native = V._writer_frame(s)
    assert native is None and frame is s


class _Value:
    """What a GEOMETRY column gives a Python writer (a ``pyspark.sql.types.Geometry``): ``getBytes`` and ``getSrid``."""

    def __init__(self, wkb, srid):
        self._wkb, self._srid = wkb, srid

    def getBytes(self):
        return self._wkb

    def getSrid(self):
        return self._srid


class _Geography(_Value):
    pass


_Geography.__name__ = "Geography"


def test_rows_of_every_native_form_give_the_same_columns():
    wkb = bytes(to_wkb(Point(1.0, 2.0)))
    names = ["name", "g"]
    cols = ["name", "g", "g_srid"]
    forms = [
        _Value(wkb, 4326),
        {"srid": 4326, "wkb": wkb},
        (4326, wkb),  # a Row: indexed like a tuple, asDict-able
    ]
    from pyspark.sql import Row

    forms[2] = Row(srid=4326, wkb=wkb)
    for form in forms:
        got, srids = V._collect_rows(
            [("a", form)], names, cols, "g", "g_srid", "native"
        )
        assert got == {"name": ["a"], "g": [wkb], "g_srid": ["4326"]}
        assert srids == {4326}


def test_a_geography_value_is_srid_4326_and_a_null_is_a_null():
    wkb = bytes(to_wkb(Point(1.0, 2.0)))
    got, srids = V._collect_rows(
        [("a", _Geography(wkb, 0)), ("b", None)],
        ["name", "g"],
        ["name", "g", "g_srid"],
        "g",
        "g_srid",
        "native",
    )
    assert got["g"] == [wkb, None] and got["g_srid"] == ["4326", None]
    assert srids == {4326}


def test_a_value_that_is_not_a_native_geometry_is_refused():
    with pytest.raises(ValueError, match=r"holds a int.*Fix: write a GEOMETRY"):
        V._collect_rows(
            [("a", 7)], ["name", "g"], ["name", "g", "g_srid"], "g", "g_srid", "native"
        )


def test_wkb_and_wkt_rows_are_collected_as_before():
    wkb = bytes(to_wkb(Point(1.0, 2.0)))
    got, srids = V._collect_rows(
        [("a", bytearray(wkb), "4326")],
        ["n", "g", "g_srid"],
        ["n", "g", "g_srid"],
        "g",
        "g_srid",
        "wkb",
    )
    assert got["g"] == [wkb] and got["g_srid"] == ["4326"] and srids == set()
    got, _ = V._collect_rows(
        [("a", "POINT (1 2)", "4326")],
        ["n", "g", "g_srid"],
        ["n", "g", "g_srid"],
        "g",
        "g_srid",
        "wkt",
    )
    assert got["g"] == [wkb]


def test_srids_refused_when_more_than_one():
    V._refuse_mixed_srids({4326}, "x")
    V._refuse_mixed_srids(set(), "x")
    with pytest.raises(
        ValueError, match=r"x: .*\(0, 4326\).*Fix: st_transform every geometry"
    ):
        V._refuse_mixed_srids({4326, 0}, "x")


def test_a_polygon_and_a_line_are_written_whole(spark, tmp_path):
    out = str(tmp_path / "o.geojson")
    geoms = [
        Polygon([(0, 0), (1, 0), (1, 1), (0, 0)]),
        LineString([(0, 0), (1, 1), (2, 0)]),
    ]
    _struct_frame(spark, geoms=geoms).coalesce(1).write.format("geojson_gbx").mode(
        "overwrite"
    ).save(out)
    ref = str(tmp_path / "ref.geojson")
    _wkb_frame(spark, geoms=geoms).coalesce(1).write.format("geojson_gbx").mode(
        "overwrite"
    ).save(ref)
    assert _layer(out) == _layer(ref)
