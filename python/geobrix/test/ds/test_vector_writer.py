import os

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BinaryType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
from shapely import LineString, MultiPolygon, Point, Polygon
from shapely import from_wkb as _from_wkb
from shapely import to_wkb

from databricks.labs.gbx.ds import _scratch
from databricks.labs.gbx.ds.vector import (
    VectorGbxWriter,
    _geometry_type_of,
    _srid_to_crs,
    _writer_col_roles,
)


def test_default_gpkg_layer_avoids_reserved_prefix():
    from databricks.labs.gbx.ds.vector import _default_gpkg_layer

    assert _default_gpkg_layer("/a/b/roads") == "roads"
    assert _default_gpkg_layer("/a/b/roads.gpkg") == "roads"
    assert _default_gpkg_layer("/a/b/gpkg") == "layer"  # reserved prefix
    assert _default_gpkg_layer("/a/b/gpkgdata") == "layer"
    assert _default_gpkg_layer("/") == "layer"  # empty stem


def test_gpkg_write_to_path_named_gpkg(spark, tmp_path):
    # Saving to a path whose stem is 'gpkg' must not fail with the GeoPackage
    # reserved-prefix error (the layer name falls back to 'layer').
    # The writer appends .gpkg so the resolved file is out + ".gpkg".
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / "gpkg")  # stem == "gpkg"
    rows = [("a", bytearray(to_wkb(Point(1.0, 2.0))), "4326", "")]
    df = spark.createDataFrame(
        rows,
        schema="name string, geom_0 binary, geom_0_srid string, geom_0_srid_proj string",
    )
    df.write.format("gpkg_gbx").mode("overwrite").save(out)  # must not raise
    # Writer resolves 'gpkg' -> 'gpkg.gpkg'; read from the resolved path.
    back = spark.read.format("gpkg_gbx").load(out + ".gpkg")
    assert back.count() == 1


def test_non_geojson_commit_streams_without_concat(spark, tmp_path, monkeypatch):
    # GPKG/Shapefile/FileGDB must append fragments per-partition (bounded driver
    # memory), NOT concat every partition into one in-memory table (which OOMs a
    # single-node driver on large inputs). Make concat_tables raise; a 2-partition
    # GPKG write must still succeed.
    import pyarrow as pa

    from databricks.labs.gbx import manager as gbx_manager

    monkeypatch.setattr(
        pa,
        "concat_tables",
        lambda *a, **k: pytest.fail("commit must not concat for GPKG"),
    )
    gbx_manager.register_sources(spark)
    out = str(tmp_path / "streamed.gpkg")
    rows = [
        ("a", bytearray(to_wkb(Point(1.0, 2.0))), "4326", ""),
        ("b", bytearray(to_wkb(Point(3.0, 4.0))), "4326", ""),
    ]
    df = spark.createDataFrame(
        rows,
        schema="name string, geom_0 binary, geom_0_srid string, geom_0_srid_proj string",
    ).repartition(2, F.col("geom_0"))
    df.write.format("gpkg_gbx").mode("overwrite").save(out)  # must not raise / concat
    assert spark.read.format("gpkg_gbx").load(out).count() == 2


def test_should_stream_policy():
    # All pyogrio single-file writers (GeoJSON, Shapefile, GPKG, OpenFileGDB) stream
    # fragments into one write (bounded driver memory, single pass).
    from databricks.labs.gbx.ds.vector import _should_stream

    assert _should_stream("GeoJSON") is True
    assert _should_stream("ESRI Shapefile") is True
    assert _should_stream("GPKG") is True
    assert _should_stream("OpenFileGDB") is True


def test_stream_record_batches_chains_and_drops_meta(tmp_path):
    import pyarrow as pa
    import pyarrow.feather as feather

    from databricks.labs.gbx.ds.vector import _stream_record_batches

    schema = pa.schema(
        [
            ("name", pa.string()),
            ("geom_0", pa.binary()),
            ("geom_0_srid", pa.string()),
            ("geom_0_srid_proj", pa.string()),
        ]
    )
    f1 = str(tmp_path / "frag1.arrow")
    f2 = str(tmp_path / "frag2.arrow")
    feather.write_feather(
        pa.table(
            {
                "name": ["a"],
                "geom_0": [b"x"],
                "geom_0_srid": ["4326"],
                "geom_0_srid_proj": [""],
            },
            schema=schema,
        ),
        f1,
    )
    feather.write_feather(
        pa.table(
            {
                "name": ["b", "c"],
                "geom_0": [b"y", b"z"],
                "geom_0_srid": ["4326", "4326"],
                "geom_0_srid_proj": ["", ""],
            },
            schema=schema,
        ),
        f2,
    )
    drop = {"geom_0_srid", "geom_0_srid_proj"}
    batches = list(_stream_record_batches([f1, f2], drop))
    assert sum(b.num_rows for b in batches) == 3  # chained across fragments
    for b in batches:
        assert b.schema.names == ["name", "geom_0"]  # meta cols dropped


def _roundtrip_streamed(spark, tmp_path, driver, name):
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / name)
    rows = [
        (str(i), None, bytearray(to_wkb(Point(float(i) / 10.0, 40.0))), "4326", "")
        for i in range(20)
    ]
    df = spark.createDataFrame(
        rows,
        schema="name string, note string, geom_0 binary, "
        "geom_0_srid string, geom_0_srid_proj string",
    ).repartition(4, F.col("geom_0"))
    df.write.format("vector_gbx").mode("overwrite").option("driverName", driver).save(
        out
    )
    back = spark.read.format("vector_gbx").load(out)
    assert back.count() == 20
    assert {r["name"] for r in back.collect()} == {str(i) for i in range(20)}
    gcol = [f.name for f in back.schema.fields if f.name.endswith("_srid")][0][:-5]
    geoms = {_from_wkb(bytes(r[gcol])).geom_type for r in back.select(gcol).collect()}
    assert geoms == {"Point"}


def test_geojson_streaming_multipartition_roundtrip(spark, tmp_path):
    # Streamed GeoJSON write round-trips all rows/geoms (incl. an all-null col).
    _roundtrip_streamed(spark, tmp_path, "GeoJSON", "streamed.geojson")


def test_shapefile_streaming_multipartition_roundtrip(spark, tmp_path):
    # Streamed Shapefile write round-trips all rows/geoms (incl. an all-null col).
    _roundtrip_streamed(spark, tmp_path, "ESRI Shapefile", "streamed_shp")


def test_gpkg_streaming_multipartition_roundtrip(spark, tmp_path):
    # Streamed GPKG write (geom column renamed to 'geom' per batch) round-trips.
    _roundtrip_streamed(spark, tmp_path, "GPKG", "streamed.gpkg")


def test_scratch_dir_unique_per_write(tmp_path):
    # Two concurrent writes to the same parent directory must NOT share a scratch
    # dir, or one write's commit cleanup (rmtree) would delete the other's
    # in-flight Arrow fragments.
    schema = StructType(
        [
            StructField("geom_0", BinaryType(), True),
            StructField("geom_0_srid", StringType(), True),
            StructField("geom_0_srid_proj", StringType(), True),
        ]
    )
    parent = str(tmp_path)
    w1 = VectorGbxWriter(f"{parent}/a.geojson", schema, "GeoJSON", {}, overwrite=True)
    w2 = VectorGbxWriter(f"{parent}/b.geojson", schema, "GeoJSON", {}, overwrite=True)
    assert w1.scratch_dir != w2.scratch_dir
    # Each write's scratch is a unique subdir under the shared hidden container
    # <parent>/.gbx_scratch/ (so a concurrent write's rmtree can't touch it, and
    # the recursive reader skips the dot-prefixed container).
    container = os.path.join(parent, _scratch.SCRATCH_CONTAINER)
    assert os.path.dirname(w1.scratch_dir) == container
    assert os.path.dirname(w2.scratch_dir) == container


def test_geometry_type_of_point_and_line():
    assert _geometry_type_of(to_wkb(Point(1, 2))) == "Point"
    assert _geometry_type_of(to_wkb(LineString([(0, 0), (1, 1)]))) == "LineString"


def test_srid_to_crs():
    assert _srid_to_crs("4326", "") == "EPSG:4326"
    assert _srid_to_crs("0", "+proj=longlat +datum=WGS84 +no_defs") == (
        "+proj=longlat +datum=WGS84 +no_defs"
    )
    assert _srid_to_crs("0", "") is None
    assert _srid_to_crs("", "") is None


def test_srid_to_crs_esri_code_labels_esri():
    # An ESRI-code SRID (54008 = World Sinusoidal, no EPSG code) must classify as
    # ESRI, not be blindly prefixed "EPSG:" (the old authority-name gap that Spec R2
    # subsumes). Routes through resolve_crs' authoritative epsg->esri classification.
    assert _srid_to_crs("54008", "") == "ESRI:54008"
    assert _srid_to_crs("102008", "") == "ESRI:102008"
    # An EPSG code still classifies EPSG.
    assert _srid_to_crs("27700", "") == "EPSG:27700"
    # An unresolvable/garbage SRID falls back to the PROJ4 string (never raises).
    assert _srid_to_crs("99999999", "+proj=longlat +datum=WGS84 +no_defs") == (
        "+proj=longlat +datum=WGS84 +no_defs"
    )
    # Unresolvable with no PROJ4 fallback -> None (CRS-less, lenient, no raise).
    assert _srid_to_crs("99999999", "") is None


def test_writer_col_roles_named_geom():
    schema = StructType(
        [
            StructField("name", StringType()),
            StructField("pop", IntegerType()),
            StructField("SHAPE", BinaryType()),
            StructField("SHAPE_srid", StringType()),
            StructField("SHAPE_srid_proj", StringType()),
        ]
    )
    geom, srid, proj, attrs = _writer_col_roles(schema)
    assert (geom, srid, proj) == ("SHAPE", "SHAPE_srid", "SHAPE_srid_proj")
    assert attrs == ["name", "pop"]


def _wkb_df(spark):
    rows = [
        ("a", 10, bytearray(to_wkb(Point(-73.9, 40.7))), "4326", ""),
        ("b", 20, bytearray(to_wkb(Point(-0.1, 51.5))), "4326", ""),
    ]
    return spark.createDataFrame(
        rows,
        schema="name string, pop int, geom_0 binary, "
        "geom_0_srid string, geom_0_srid_proj string",
    )


def test_geojson_roundtrip_single_partition(spark, tmp_path):
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / "out.geojson")
    _wkb_df(spark).coalesce(1).write.format("vector_gbx").mode("overwrite").option(
        "driverName", "GeoJSON"
    ).save(out)

    back = spark.read.format("vector_gbx").load(out)
    assert back.count() == 2
    got = {r["name"]: r["pop"] for r in back.collect()}
    assert got == {"a": 10, "b": 20}
    gcol = [f.name for f in back.schema.fields if f.name.endswith("_srid")][0][:-5]
    geoms = {_from_wkb(bytes(r[gcol])).geom_type for r in back.select(gcol).collect()}
    assert geoms == {"Point"}


def test_multi_partition_merge(spark, tmp_path):
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / "multi.geojson")
    rows = [
        (str(i), i, bytearray(to_wkb(Point(float(i) / 10.0, 40.0))), "4326", "")
        for i in range(50)
    ]
    df = spark.createDataFrame(
        rows,
        schema="name string, pop int, geom_0 binary, "
        "geom_0_srid string, geom_0_srid_proj string",
    ).repartition(4, F.col("geom_0"))
    assert df.rdd.getNumPartitions() == 4
    df.write.format("vector_gbx").mode("overwrite").option(
        "driverName", "GeoJSON"
    ).save(out)
    back = spark.read.format("vector_gbx").load(out)
    assert back.count() == 50
    assert {r["name"] for r in back.collect()} == {str(i) for i in range(50)}


def test_crs_roundtrips(spark, tmp_path):
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / "crs.geojson")
    _wkb_df(spark).coalesce(1).write.format("vector_gbx").mode("overwrite").option(
        "driverName", "GeoJSON"
    ).save(out)
    back = spark.read.format("vector_gbx").load(out)
    scol = [f.name for f in back.schema.fields if f.name.endswith("_srid")][0]
    assert {r[scol] for r in back.select(scol).collect()} == {"4326"}


def test_geometry_type_override(spark, tmp_path):
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / "poly.geojson")
    poly = to_wkb(Polygon([(0, 0), (0, 1), (1, 1), (0, 0)]))
    df = spark.createDataFrame(
        [("p", bytearray(poly), "4326", "")],
        schema="name string, geom_0 binary, geom_0_srid string, "
        "geom_0_srid_proj string",
    )
    df.coalesce(1).write.format("vector_gbx").mode("overwrite").option(
        "driverName", "GeoJSON"
    ).option("geometryType", "Polygon").save(out)
    back = spark.read.format("vector_gbx").load(out)
    gcol = [f.name for f in back.schema.fields if f.name.endswith("_srid")][0][:-5]
    assert _from_wkb(bytes(back.collect()[0][gcol])).geom_type == "Polygon"


def test_append_mode_rejected(spark, tmp_path):
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / "exists.geojson")
    _wkb_df(spark).coalesce(1).write.format("vector_gbx").mode("overwrite").option(
        "driverName", "GeoJSON"
    ).save(out)
    with pytest.raises(Exception) as ei:
        _wkb_df(spark).write.format("vector_gbx").mode("append").option(
            "driverName", "GeoJSON"
        ).save(out)
    assert "append" in str(ei.value).lower()


@pytest.mark.parametrize(
    "fmt,target",
    [
        ("geojson_gbx", "named.geojson"),
        ("gpkg_gbx", "named.gpkg"),
        ("shapefile_gbx", "named.shp"),
    ],
)
def test_named_writer_roundtrip(spark, tmp_path, fmt, target):
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / target)
    _wkb_df(spark).coalesce(1).write.format(fmt).mode("overwrite").save(out)
    back = spark.read.format(fmt).load(out)
    assert back.count() == 2
    gcol = [f.name for f in back.schema.fields if f.name.endswith("_srid")][0][:-5]
    assert {
        _from_wkb(bytes(r[gcol])).geom_type for r in back.select(gcol).collect()
    } == {"Point"}


def test_file_gdb_writer_roundtrip(spark, tmp_path):
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / "out.gdb")
    _wkb_df(spark).coalesce(1).write.format("file_gdb_gbx").mode("overwrite").save(out)
    back = spark.read.format("file_gdb_gbx").load(out)
    assert back.count() == 2


def test_gpkg_reads_from_readonly_dir(spark, tmp_path):
    # GPKG written by the writer must read back even when the file/dir are
    # read-only (simulating a read-only Volume) -- i.e. no WAL that forces a
    # reader-side checkpoint write.
    import os
    import stat

    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / "ro.gpkg")
    _wkb_df(spark).coalesce(1).write.format("gpkg_gbx").mode("overwrite").save(out)
    # make the output file + its dir read-only
    os.chmod(out, stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)
    os.chmod(str(tmp_path), stat.S_IRUSR | stat.S_IXUSR | stat.S_IRGRP | stat.S_IXGRP)
    try:
        back = spark.read.format("gpkg_gbx").load(out)
        assert back.count() == 2
    finally:
        os.chmod(str(tmp_path), 0o755)
        os.chmod(out, 0o644)


def test_file_gdb_multi_fragment_streaming(spark, tmp_path):
    """Multi-partition FileGDB write: fragment streaming must produce the same row
    count and preserve attribute + geometry values (no full-dataset in-memory concat
    before the write). Uses >1 partition so at least two fragments land.
    """
    from shapely import from_wkb as _from_wkb

    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    # Build a small dataset that is guaranteed to span multiple partitions. Use
    # Polygon geometry so we exercise the geometry survival path (not just Point).
    from shapely import Polygon as _Polygon

    def _box(x, y):
        return bytearray(
            to_wkb(_Polygon([(x, y), (x + 1, y), (x + 1, y + 1), (x, y + 1), (x, y)]))
        )

    rows = [(f"feat_{i}", i * 10, _box(float(i), 0.0), "4326", "") for i in range(10)]
    df = spark.createDataFrame(
        rows,
        schema="name string, pop int, geom_0 binary, geom_0_srid string, geom_0_srid_proj string",
    ).repartition(
        3, F.col("name")
    )  # force >=2 fragments

    out = str(tmp_path / "multi.gdb")
    df.write.format("file_gdb_gbx").mode("overwrite").save(out)

    back = spark.read.format("file_gdb_gbx").load(out)
    rows_back = back.collect()

    # Row count must survive streaming + transaction batching.
    assert len(rows_back) == 10, f"expected 10 rows, got {len(rows_back)}"

    # Attribute values must survive intact.
    names_back = {r["name"] for r in rows_back}
    assert names_back == {
        f"feat_{i}" for i in range(10)
    }, f"name mismatch: {names_back}"
    pops_back = {r["name"]: r["pop"] for r in rows_back}
    for i in range(10):
        assert (
            pops_back[f"feat_{i}"] == i * 10
        ), f"pop mismatch for feat_{i}: {pops_back[f'feat_{i}']}"

    # Geometry must survive (non-null, correct type). OpenFileGDB promotes Polygon
    # to MultiPolygon in the layer geometry type, so accept both.
    gcol = next(
        f.name
        for f in back.schema.fields
        if f.name not in ("name", "pop")
        and not f.name.endswith(("_srid", "_srid_proj"))
    )
    geom_types = {
        _from_wkb(bytes(r[gcol])).geom_type for r in rows_back if r[gcol] is not None
    }
    assert geom_types <= {
        "Polygon",
        "MultiPolygon",
    }, f"geometry type mismatch: {geom_types}"
    assert len(geom_types) > 0, "no non-null geometries read back"


def test_gpkg_output_uses_format_default_geom_name(spark, tmp_path):
    # GPKG output should use the format-default geometry column name `geom`,
    # not the input column name, so an arbitrary input name doesn't leak out.
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / "out.gpkg")
    rows = [("a", bytearray(to_wkb(Point(1.0, 2.0))), "4326", "")]
    df = spark.createDataFrame(
        rows, schema="name string, the_geom binary, epsg string, p4 string"
    )
    (
        df.write.format("gpkg_gbx")
        .mode("overwrite")
        .option("geomCol", "the_geom")
        .option("sridCol", "epsg")
        .save(out)
    )
    import pyogrio

    info = pyogrio.read_info(out)
    assert info["geometry_name"] == "geom"


def test_classic_write_path_roundtrip(spark, tmp_path):
    # Exercise the classic pyogrio.raw.write fallback path directly (write_arrow
    # works locally so the auto-fallback won't trigger here) to prove the
    # arrow-table -> (geometry, field_data, fields) conversion round-trips.
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    import os
    import tempfile

    import pyarrow as pa

    from databricks.labs.gbx.ds.vector import VectorGbxWriter

    out = str(tmp_path / "classic.gpkg")
    w = VectorGbxWriter(
        out, _wkb_df(spark).schema, "GPKG", {"driverName": "GPKG"}, True
    )
    tbl = pa.table(
        {
            "name": ["a", "b"],
            "pop": [10, 20],
            "geom_0": [
                bytearray(to_wkb(Point(-73.9, 40.7))),
                bytearray(to_wkb(Point(-0.1, 51.5))),
            ],
            "geom_0_srid": ["4326", "4326"],
            "geom_0_srid_proj": ["", ""],
        }
    )
    d = tempfile.mkdtemp()
    local_out = os.path.join(d, "classic.gpkg")
    w._write_local_classic([tbl], local_out, "Point", "EPSG:4326")
    back = spark.read.format("gpkg_gbx").load(local_out)
    assert back.count() == 2


# ---------------------------------------------------------------------------
# Shapefile zip=true option
# ---------------------------------------------------------------------------


def test_shapefile_zip_output_naming():
    """zip=true path-normalisation: bare stem, .shp, and .shp.zip all land at .shp.zip."""
    from databricks.labs.gbx.ds.vector import VectorGbxWriter

    schema = StructType(
        [
            StructField("geom_0", BinaryType(), True),
            StructField("geom_0_srid", StringType(), True),
            StructField("geom_0_srid_proj", StringType(), True),
        ]
    )
    opts_base = {"driverName": "ESRI Shapefile", "zip": "true"}

    w1 = VectorGbxWriter("/tmp/roads", schema, "ESRI Shapefile", opts_base, True)
    assert w1.path == "/tmp/roads.shp.zip", w1.path

    w2 = VectorGbxWriter("/tmp/roads.shp", schema, "ESRI Shapefile", opts_base, True)
    assert w2.path == "/tmp/roads.shp.zip", w2.path

    w3 = VectorGbxWriter(
        "/tmp/roads.shp.zip", schema, "ESRI Shapefile", opts_base, True
    )
    assert w3.path == "/tmp/roads.shp.zip", w3.path


def test_shapefile_zip_ignored_for_other_drivers():
    """zip=true is silently ignored for non-Shapefile drivers."""
    from databricks.labs.gbx.ds.vector import VectorGbxWriter

    schema = StructType(
        [
            StructField("geom_0", BinaryType(), True),
            StructField("geom_0_srid", StringType(), True),
            StructField("geom_0_srid_proj", StringType(), True),
        ]
    )
    w = VectorGbxWriter(
        "/tmp/out.geojson",
        schema,
        "GeoJSON",
        {"driverName": "GeoJSON", "zip": "true"},
        True,
    )
    assert w.path == "/tmp/out.geojson"
    assert w.zip is False


def test_filegdb_zip_output_naming():
    """zip=true for OpenFileGDB: bare stem, .gdb, and .gdb.zip all land at .gdb.zip."""
    from databricks.labs.gbx.ds.vector import VectorGbxWriter

    schema = StructType(
        [
            StructField("geom_0", BinaryType(), True),
            StructField("geom_0_srid", StringType(), True),
            StructField("geom_0_srid_proj", StringType(), True),
        ]
    )
    opts = {"driverName": "OpenFileGDB", "zip": "true"}
    assert (
        VectorGbxWriter("/tmp/roads", schema, "OpenFileGDB", opts, True).path
        == "/tmp/roads.gdb.zip"
    )
    assert (
        VectorGbxWriter("/tmp/roads.gdb", schema, "OpenFileGDB", opts, True).path
        == "/tmp/roads.gdb.zip"
    )
    assert (
        VectorGbxWriter("/tmp/roads.gdb.zip", schema, "OpenFileGDB", opts, True).path
        == "/tmp/roads.gdb.zip"
    )


def test_zip_honored_per_driver():
    """zip=true is honored only for the directory/sidecar writers (Shapefile, FileGDB)."""
    from databricks.labs.gbx.ds.vector import VectorGbxWriter

    schema = StructType(
        [
            StructField("geom_0", BinaryType(), True),
            StructField("geom_0_srid", StringType(), True),
            StructField("geom_0_srid_proj", StringType(), True),
        ]
    )

    def zflag(driver):
        return VectorGbxWriter(
            "/tmp/x", schema, driver, {"driverName": driver, "zip": "true"}, True
        ).zip

    assert zflag("ESRI Shapefile") is True
    assert zflag("OpenFileGDB") is True
    assert zflag("GPKG") is False
    assert zflag("GeoJSON") is False


def test_zip_gdb_bundle_preserves_top_level_dir(tmp_path):
    """A .gdb directory packs into .gdb.zip with the .gdb folder at the archive root."""
    import zipfile

    from databricks.labs.gbx.ds.vector import _zip_gdb_bundle

    gdb = tmp_path / "roads.gdb"
    (gdb / "sub").mkdir(parents=True)
    (gdb / "a00000001.gdbtable").write_bytes(b"x")
    (gdb / "gdb").write_bytes(b"y")  # FileGDB has a file literally named 'gdb'
    (gdb / "sub" / "nested.bin").write_bytes(b"z")
    zp = str(tmp_path / "roads.gdb.zip")
    _zip_gdb_bundle(str(gdb), zp)
    names = sorted(zipfile.ZipFile(zp).namelist())
    assert names, "archive is empty"
    assert all(n.startswith("roads.gdb/") for n in names), names
    assert "roads.gdb/a00000001.gdbtable" in names
    assert "roads.gdb/sub/nested.bin" in names


def test_shapefile_zip_produces_single_file(spark, tmp_path):
    """zip=true writes a single .shp.zip file, not a directory or sidecar set."""
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / "roads")
    _wkb_df(spark).coalesce(1).write.format("shapefile_gbx").mode("overwrite").option(
        "zip", "true"
    ).save(out)
    expected = str(tmp_path / "roads.shp.zip")
    assert os.path.isfile(expected), f"Expected {expected} to exist"
    # No bare sidecar files in the parent dir.
    names = os.listdir(str(tmp_path))
    sidecars = [n for n in names if n.startswith("roads.") and not n.endswith(".zip")]
    assert sidecars == [], f"Unexpected sidecar files: {sidecars}"


def test_shapefile_zip_archive_contents(spark, tmp_path):
    """The .shp.zip archive contains .shp/.shx/.dbf at the archive root (no subdir)."""
    import zipfile

    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / "bundle")
    _wkb_df(spark).coalesce(1).write.format("shapefile_gbx").mode("overwrite").option(
        "zip", "true"
    ).save(out)
    zip_path = str(tmp_path / "bundle.shp.zip")
    assert os.path.isfile(zip_path)
    with zipfile.ZipFile(zip_path) as zf:
        names = zf.namelist()
    # Must have .shp, .shx, .dbf at root (no subdirectory prefix)
    assert any(n.endswith(".shp") and "/" not in n for n in names), names
    assert any(n.endswith(".shx") and "/" not in n for n in names), names
    assert any(n.endswith(".dbf") and "/" not in n for n in names), names


def test_shapefile_zip_roundtrip(spark, tmp_path):
    """zip=true multi-partition write round-trips via shapefile_gbx reader."""
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / "roundtrip")
    rows = [
        (str(i), bytearray(to_wkb(Point(float(i), 40.0))), "4326", "")
        for i in range(10)
    ]
    df = spark.createDataFrame(
        rows,
        schema="name string, geom_0 binary, geom_0_srid string, geom_0_srid_proj string",
    ).repartition(3, F.col("geom_0"))
    df.write.format("shapefile_gbx").mode("overwrite").option("zip", "true").save(out)

    zip_path = str(tmp_path / "roundtrip.shp.zip")
    assert os.path.isfile(zip_path)
    # Read back via shapefile_gbx (uses /vsizip/ internally)
    back = spark.read.format("shapefile_gbx").load(zip_path)
    assert back.count() == 10
    gcol = [f.name for f in back.schema.fields if f.name.endswith("_srid")][0][:-5]
    geom_types = {
        _from_wkb(bytes(r[gcol])).geom_type for r in back.select(gcol).collect()
    }
    assert geom_types == {"Point"}


def test_shapefile_no_zip_no_regression(spark, tmp_path):
    """zip=false (default) shapefile write still produces sidecar files, not a zip."""
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / "nozip_shp")
    _wkb_df(spark).coalesce(1).write.format("shapefile_gbx").mode("overwrite").save(out)
    # The shapefile sidecar files land either in the parent dir (e.g. nozip_shp.shp)
    # or inside the output directory (nozip_shp/nozip_shp.shp), depending on the path.
    # Either way, there must be no .zip file anywhere, and the reader must round-trip.
    import glob

    zip_files = glob.glob(str(tmp_path / "*.zip"))
    assert zip_files == [], f"Unexpected .zip in {zip_files}"
    back = spark.read.format("shapefile_gbx").load(out)
    assert back.count() == 2


def test_non_streaming_fallback_writes_and_roundtrips(spark, tmp_path):
    """Non-streaming drivers (FlatGeobuf, etc.) produce correct output by writing
    fragments with bounded memory usage (generator-based, not list-based). This is
    a regression test to ensure the fix doesn't break output correctness."""
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / "nonstream.fgb")
    rows = [
        (str(i), i, bytearray(to_wkb(Point(float(i) / 10.0, 40.0))), "4326", "")
        for i in range(6)
    ]
    df = spark.createDataFrame(
        rows,
        schema="name string, pop int, geom_0 binary, "
        "geom_0_srid string, geom_0_srid_prop string",
    ).repartition(
        3, F.col("geom_0")
    )  # 3 fragments

    # Write using non-streaming driver
    df.write.format("vector_gbx").mode("overwrite").option(
        "driverName", "FlatGeobuf"
    ).save(out)

    # Read back and verify all rows and geometries are intact
    back = spark.read.format("vector_gbx").load(out)
    assert back.count() == 6
    got_names = {r["name"] for r in back.collect()}
    assert got_names == {str(i) for i in range(6)}
    got_pops = {r["pop"] for r in back.collect()}
    assert got_pops == set(range(6))


def test_non_streaming_fallback_roundtrip_output_equivalence(spark, tmp_path):
    """Non-streaming driver write (with lazy fragment reading) must round-trip
    all rows and geometries without loss."""
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    out = str(tmp_path / "nonstream_roundtrip.fgb")
    rows = [
        (str(i), i, bytearray(to_wkb(Point(float(i) / 10.0, 40.0))), "4326", "")
        for i in range(20)
    ]
    df = spark.createDataFrame(
        rows,
        schema="name string, pop int, geom_0 binary, "
        "geom_0_srid string, geom_0_srid_prop string",
    ).repartition(
        4, F.col("geom_0")
    )  # 4 partitions

    df.write.format("vector_gbx").mode("overwrite").option(
        "driverName", "FlatGeobuf"
    ).save(out)

    # Read back and verify all rows and geometries are intact.
    back = spark.read.format("vector_gbx").load(out)
    assert back.count() == 20
    got_names = {r["name"] for r in back.collect()}
    assert got_names == {str(i) for i in range(20)}
    got_pops = {r["pop"] for r in back.collect()}
    assert got_pops == set(range(20))
    gcol = [f.name for f in back.schema.fields if f.name.endswith("_srid")][0][:-5]
    geom_types = {
        _from_wkb(bytes(r[gcol])).geom_type for r in back.select(gcol).collect()
    }
    assert geom_types == {"Point"}


def test_write_local_streams_generator_without_materializing(tmp_path, monkeypatch):
    # The whole-RAM finding: the non-streaming fallback (_write_local, reached via
    # commit()'s else branch) must consume its tables iterable LAZILY -- pulling and
    # writing one fragment at a time -- never draining the whole generator before the
    # first write. Call _write_local directly (in-process, so patching pyogrio is
    # observable; the Spark DataSource commit() runs in a worker where it is not) with
    # a counting generator and assert only ONE table is pulled before the first write.
    import pyarrow as pa
    import pyogrio

    from databricks.labs.gbx.ds.vector import VectorGbxWriter

    w = object.__new__(VectorGbxWriter)
    w.driver = "GeoJSON"  # Arrow-write supported -> exercises the streaming Arrow path
    w.geom_col, w.srid_col, w.proj_col = "geom_0", "geom_0_srid", "geom_0_srid_proj"
    w.layer_name = ""
    w.path = str(tmp_path / "streamed.geojson")

    schema = pa.schema(
        [
            ("geom_0", pa.binary()),
            ("geom_0_srid", pa.string()),
            ("geom_0_srid_proj", pa.string()),
        ]
    )

    def _tbl(i):
        return pa.table(
            {
                "geom_0": [to_wkb(Point(float(i), float(i)))],
                "geom_0_srid": ["4326"],
                "geom_0_srid_proj": [""],
            },
            schema=schema,
        )

    pulled = {"n": 0}
    pulled_at_first_write = {"v": None}

    def _gen():
        for i in range(5):
            pulled["n"] += 1
            yield _tbl(i)

    real_write = pyogrio.write_arrow

    def spy_write(*a, **k):
        if pulled_at_first_write["v"] is None:
            pulled_at_first_write["v"] = pulled["n"]
        return real_write(*a, **k)

    monkeypatch.setattr(pyogrio, "write_arrow", spy_write)

    w._write_local(_gen(), w.path, "Point", "EPSG:4326")

    # Exactly one table pulled before the first write => lazy streaming, not
    # whole-generator materialization; and all five were eventually written.
    assert pulled_at_first_write["v"] == 1
    assert pulled["n"] == 5


@pytest.mark.parametrize(
    "driver,name",
    [("GPKG", "o.gpkg"), ("GeoJSON", "o.geojson"), ("ESRI Shapefile", "o.shp")],
)
def test_other_drivers_accept_columns_named_shape_and_objectid(tmp_path, driver, name):
    """Only a FileGDB layer reserves ``SHAPE`` and ``OBJECTID``: every other writer takes
    columns with those names as ordinary attributes, with no refusal and no warning."""
    import warnings

    import pyogrio

    schema = StructType(
        [
            StructField("shape", StringType()),
            StructField("OBJECTID", IntegerType()),
            StructField("geom_0", BinaryType()),
            StructField("geom_0_srid", StringType()),
            StructField("geom_0_srid_proj", StringType()),
        ]
    )
    rows = [
        ("a", 7, bytearray(to_wkb(Point(1.0, 2.0))), "4326", ""),
        ("b", 8, bytearray(to_wkb(Point(3.0, 4.0))), "4326", ""),
    ]
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        w = VectorGbxWriter(str(tmp_path / name), schema, driver, {}, True)
        w.commit([w.write(iter(rows))])
    assert not [c for c in caught if "file_gdb_gbx" in str(c.message)]
    fields = list(pyogrio.read_info(w.path)["fields"])
    assert "shape" in fields and "OBJECTID" in fields
    got = pyogrio.read_dataframe(w.path)
    assert sorted(got["shape"]) == ["a", "b"]
    assert sorted(int(v) for v in got["OBJECTID"]) == [7, 8]


_MIXED = [
    Point(10, 50),
    LineString([(10, 50), (11, 51), (12, 50)]),
    Polygon([(10, 50), (11, 50), (11, 51), (10, 51), (10, 50)]),
]


@pytest.mark.parametrize(
    "driver,name", [("GML", "o.gml"), ("GPKG", "o.gpkg"), ("FlatGeobuf", "o.fgb")]
)
@pytest.mark.parametrize(
    "parts",
    [[[1], [2, 0]], [[0, 1, 2]], [[2], [0], [1]]],
    ids=["line-first", "point-first", "polygon-first"],
)
def test_a_layer_of_mixed_geometry_types_keeps_each_type(tmp_path, driver, name, parts):
    """A frame mixing types is written as a layer of any geometry, whatever partition comes
    first. Typing the layer by the first geometry made GML's schema declare a LineString
    layer, and GDAL then read the polygon back as its ring."""
    import pyogrio

    schema = StructType(
        [
            StructField("id", IntegerType()),
            StructField("geom_0", BinaryType()),
            StructField("geom_0_srid", StringType()),
        ]
    )
    w = VectorGbxWriter(str(tmp_path / name), schema, driver, {}, True)
    w.commit(
        [
            w.write(iter([(i, bytearray(to_wkb(_MIXED[i])), "4326") for i in part]))
            for part in parts
        ]
    )
    got = pyogrio.read_dataframe(w.path)
    assert {g.normalize().wkt for g in got.geometry} == {
        g.normalize().wkt for g in _MIXED
    }
    assert pyogrio.read_info(w.path)["geometry_type"] == "Unknown"


def _write_layer(tmp_path, driver, name, parts):
    """Write each part (a list of shapely geometries) as one partition; return the written path."""
    schema = StructType(
        [
            StructField("id", IntegerType()),
            StructField("geom_0", BinaryType()),
            StructField("geom_0_srid", StringType()),
        ]
    )
    w = VectorGbxWriter(str(tmp_path / name), schema, driver, {}, True)
    w.commit(
        [
            w.write(iter([(i, bytearray(to_wkb(g)), "4326") for i, g in enumerate(p)]))
            for p in parts
        ]
    )
    return w.path


_POLY = Polygon([(10, 50), (11, 50), (11, 51), (10, 51), (10, 50)])
_MPOLY = MultiPolygon([Polygon([(12, 50), (13, 50), (13, 51), (12, 50)])])


@pytest.mark.parametrize(
    "driver,name", [("GPKG", "o.gpkg"), ("FlatGeobuf", "o.fgb"), ("GML", "o.gml")]
)
def test_polygons_and_multipolygons_are_a_layer_of_any_geometry_each_kept_as_written(
    tmp_path, driver, name
):
    """Single and multi forms of one type are not promoted to Multi: the layer is of any geometry, and each geometry
    comes back in the form it was written."""
    import pyogrio

    path = _write_layer(tmp_path, driver, name, [[_POLY], [_MPOLY]])
    assert pyogrio.read_info(path)["geometry_type"] == "Unknown"
    got = pyogrio.read_dataframe(path)
    assert {g.normalize().wkt for g in got.geometry} == {
        _POLY.normalize().wkt,
        _MPOLY.normalize().wkt,
    }


@pytest.mark.parametrize(
    "driver,name",
    [("GPKG", "o.gpkg"), ("FlatGeobuf", "o.fgb"), ("ESRI Shapefile", "o.shp")],
)
def test_a_layer_whose_geometries_all_carry_z_is_declared_3d(tmp_path, driver, name):
    """The layer type keeps Z: a 2D type made the format drop or ignore the heights."""
    import pyogrio

    a = Polygon([(10, 50, 1.0), (11, 50, 2.0), (11, 51, 3.0), (10, 50, 1.0)])
    b = Polygon([(12, 50, 4.0), (13, 50, 5.0), (13, 51, 6.0), (12, 50, 4.0)])
    path = _write_layer(tmp_path, driver, name, [[a], [b]])
    assert pyogrio.read_info(path)["geometry_type"] == "Polygon Z"
    got = pyogrio.read_dataframe(path)
    assert all(g.has_z for g in got.geometry)
    assert sorted(z for g in got.geometry for *_, z in g.exterior.coords) == sorted(
        z for g in (a, b) for *_, z in g.exterior.coords
    )


def test_a_geopackage_mixing_2d_and_3d_keeps_each_geometrys_dimension(tmp_path):
    """Z is never made up: a GeoPackage stores each geometry as it is, so the 2D one comes back 2D and the 3D one
    keeps its heights under a 3D layer."""
    import pyogrio

    flat = Polygon([(10, 50), (11, 50), (11, 51), (10, 50)])
    high = Polygon([(12, 50, 4.0), (13, 50, 5.0), (13, 51, 6.0), (12, 50, 4.0)])
    path = _write_layer(tmp_path, "GPKG", "o.gpkg", [[flat], [high]])
    assert pyogrio.read_info(path)["geometry_type"] == "Polygon Z"
    got = {g.normalize().wkt: g.has_z for g in pyogrio.read_dataframe(path).geometry}
    assert got == {flat.normalize().wkt: False, high.normalize().wkt: True}


def test_a_one_dimension_format_refuses_a_mix_of_2d_and_3d_geometries(tmp_path):
    flat = Polygon([(10, 50), (11, 50), (11, 51), (10, 50)])
    high = Polygon([(12, 50, 4.0), (13, 50, 5.0), (13, 51, 6.0), (12, 50, 4.0)])
    with pytest.raises(ValueError, match="mix 2D and 3D.*Fix: write one dimension"):
        _write_layer(tmp_path, "ESRI Shapefile", "o.shp", [[flat], [high]])


@pytest.mark.parametrize("before", [None, "WAL"], ids=["unset", "user-set"])
def test_a_geopackage_write_and_read_leave_the_sqlite_journal_option_as_they_found_it(
    volume_like_tmp, before
):
    """A GPKG is written (and read) with OGR_SQLITE_JOURNAL=DELETE so no WAL is left for a reader on a read-only Volume
    to checkpoint. The option is process-wide in GDAL: it is set for the write or read only, and the session's own
    value (or none) comes back after it."""
    import pyogrio

    from databricks.labs.gbx.ds.vector import VectorGbxDataSource

    key = "OGR_SQLITE_JOURNAL"
    pyogrio.set_gdal_config_options({key: before})
    seen = []
    real = pyogrio.write_arrow

    def spy(*a, **k):
        seen.append(pyogrio.get_gdal_config_option(key))
        return real(*a, **k)

    pyogrio.write_arrow, saved = spy, pyogrio.write_arrow
    try:
        schema = StructType(
            [
                StructField("id", IntegerType()),
                StructField("geom_0", BinaryType()),
                StructField("geom_0_srid", StringType()),
            ]
        )
        # the writer assembles on local disk and copies over: it writes under a Volume-like tmp_path
        w = VectorGbxWriter(str(volume_like_tmp / "j.gpkg"), schema, "GPKG", {}, True)
        w.commit([w.write(iter([(1, bytearray(to_wkb(Point(1, 2))), "4326")]))])
        assert seen and set(seen) == {"DELETE"}  # the writes
        assert pyogrio.get_gdal_config_option(key) == before
        real_info = pyogrio.read_info

        def info_spy(*a, **k):
            seen.append(("read", pyogrio.get_gdal_config_option(key)))
            return real_info(*a, **k)

        pyogrio.read_info = info_spy
        try:
            VectorGbxDataSource({"path": w.path, "driverName": "GPKG"}).schema()
        finally:
            pyogrio.read_info = real_info
        assert ("read", "DELETE") in seen
        assert pyogrio.get_gdal_config_option(key) == before
        assert pyogrio.read_info(w.path)["features"] == 1
    finally:
        pyogrio.write_arrow = saved
        pyogrio.set_gdal_config_options({key: None})


def test_two_interleaved_reads_hold_the_sqlite_journal_until_the_last_one_ends():
    """Two generator reads open at once (a zip of two layers): the first to end must not put the session's value back
    while the other still reads; the last to end does."""
    import pyogrio

    from databricks.labs.gbx.ds import vector

    key = "OGR_SQLITE_JOURNAL"
    pyogrio.set_gdal_config_options({key: "WAL"})

    @vector._sqlite_delete_journal
    def read(n):
        for i in range(n):
            yield pyogrio.get_gdal_config_option(key)

    try:
        a, b = read(2), read(2)
        assert next(a) == "DELETE"
        assert next(b) == "DELETE"
        assert list(a) == ["DELETE"]  # A ends
        assert pyogrio.get_gdal_config_option(key) == "DELETE"  # B still reads
        assert list(b) == ["DELETE"]  # B ends
        assert pyogrio.get_gdal_config_option(key) == "WAL"
    finally:
        pyogrio.set_gdal_config_options({key: None})


def test_vector_writer_accepts_projjson_in_srid_proj(spark, tmp_path):
    # gbx_geoparquet_read puts PROJJSON (not PROJ4) in <g>_srid_proj; the vector writers must take it (R9).
    import json

    import pyproj

    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    pj = json.dumps(pyproj.CRS.from_epsg(27700).to_json_dict())
    out = str(tmp_path / "pj.gpkg")
    rows = [("a", bytearray(to_wkb(Point(530000.0, 180000.0))), "0", pj)]
    df = spark.createDataFrame(
        rows,
        schema="name string, geom_0 binary, geom_0_srid string, geom_0_srid_proj string",
    )
    df.write.format("gpkg_gbx").mode("overwrite").save(out)
    back = spark.read.format("gpkg_gbx").load(out).collect()
    # the reader names its columns geom / geom_srid; the PROJJSON resolved to EPSG:27700 on the way in
    assert len(back) == 1 and back[0]["geom_srid"] == "27700"
