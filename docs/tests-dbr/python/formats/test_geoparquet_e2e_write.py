"""GeoParquet end to end on Databricks: the writer. Every source kind (managed Delta, managed Iceberg v3, a path-based
Delta table, a vector_gbx WKB frame), both versions, the files it leaves (patched, checked, published, in several row
groups), the covering types, the edges and SRID-0 cases, and the refusals. Item numbers name the must-cover list.
"""

import json
import subprocess
import sys
from pathlib import Path

import pytest
import shapely

sys.path.insert(0, str(Path(__file__).parent))
from _gpq_files import close_to, mover  # noqa: E402
from _helpers import first_part, footer_facts, logical_types, part_files, row_groups, save_table, simple, wkb_rows  # noqa: E402

from databricks.labs.gbx.core.crs import crs_equal  # noqa: E402
from databricks.labs.gbx.geoparquet import GeoParquetError, gbx_geoparquet_evaluate, gbx_geoparquet_read, gbx_geoparquet_write  # noqa: E402

SCHEMAS = Path(__file__).parent / "fixtures" / "schemas"
PROJJSON_URL = "https://proj.org/schemas/v0.7/projjson.schema.json"
TWO_ROWS = ("SELECT id, st_geomfromwkt(w, 27700) AS geometry FROM VALUES (1, 'POINT (530000 180000)'), "
            "(2, 'POLYGON ((530000 180000, 531000 180000, 531000 181000, 530000 180000))') t(id, w)")  # fmt: skip


@pytest.fixture(scope="module")
def sources(gpq, rec):
    """The same two rows as a managed Delta table, a managed Iceberg v3 table and a path-based Delta table. A runtime
    that cannot create the Iceberg v3 table (DBR 17.3) records why and leaves the Iceberg source out."""
    base = f"{gpq.catalog}.{gpq.schema}"
    gpq.spark.sql(f"CREATE OR REPLACE TABLE {base}.src_delta AS {TWO_ROWS}")
    path = gpq.volume + "/delta/src"
    gpq.spark.sql(TWO_ROWS).write.format("delta").mode("overwrite").save(path)
    out = {"delta": f"{base}.src_delta", "path": path}
    try:
        gpq.spark.sql(f"CREATE OR REPLACE TABLE {base}.src_ice USING ICEBERG TBLPROPERTIES ('format-version' = '3') AS {TWO_ROWS}")
        out["iceberg"] = f"{base}.src_ice"
        rec("iceberg_v3_source", "created", ok=True)
    except Exception as e:  # recorded, not asserted: the runtime's own answer
        rec("iceberg_v3_source", f"{type(e).__name__}: {str(e).splitlines()[0][:200]}", ok=False)
    return out


def _geo(out):
    return json.loads(footer_facts(out).kv["geo"])


def _pip(*names):
    """Import each package, installing it first when the runtime does not have it (a test-only need)."""
    import importlib

    for name in names:
        try:
            importlib.import_module(name)
        except ImportError:
            subprocess.run([sys.executable, "-m", "pip", "install", "-q", name], check=True)
            importlib.invalidate_caches()


@pytest.mark.smoke
def test_smoke_writer_2_0_from_a_delta_table(gpq, rec, sources):
    out = gpq.volume + "/out/smoke_20"
    result = gbx_geoparquet_write(gpq.spark, sources["delta"], out, mode="overwrite")
    rec("smoke_write", {"rows": result["rows"], "files": result["files"], "notes": result["notes"]}, ok=result["rows"] == 2)
    assert result["rows"] == 2 and _geo(out)["version"] == "2.0.0"
    assert simple(gbx_geoparquet_read(gpq.spark, out), "geometry") == "geometry(27700)"


@pytest.mark.parametrize("version", ["2.0", "1.1"])
def test_writer_from_every_source(gpq, sources, version):
    """Items 22 and 26: managed Delta, managed Iceberg v3 and a path-based Delta table write the same file, which
    GeoBrix reads back, and which Databricks' own reader opens as GEOMETRY(27700) for 2.0."""
    for kind, source in sources.items():
        out = f"{gpq.volume}/out/{kind}_{version}"
        result = gbx_geoparquet_write(gpq.spark, source, out, version=version, mode="overwrite")
        assert result["rows"] == 2 and result["version"] == ("2.0.0" if version == "2.0" else "1.1.0"), kind
        assert _geo(out)["version"] == result["version"]
        back = gbx_geoparquet_read(gpq.spark, out)
        assert simple(back, "geometry") == "geometry(27700)" and back.count() == 2, kind
        close_to(wkb_rows(back, "geometry"), ["POINT (530000 180000)",
                 "POLYGON ((530000 180000, 531000 180000, 531000 181000, 530000 180000))"], atol=0)  # fmt: skip
        native = gpq.spark.read.parquet(out)
        assert simple(native, "geometry") == ("geometry(27700)" if version == "2.0" else "binary"), kind


def test_part_files_are_patched_checked_and_published(gpq, rec):
    """Item 22: Spark writes to scratch, each part file is patched there and checked against its real footer, and only
    then do the parts reach the folder: every file is a part with the geo key and the logical type, scratch is gone,
    the counts add up, and one write that is split into several files and several row groups reads back whole."""
    table = f"{gpq.catalog}.{gpq.schema}.many_rows"
    gpq.spark.sql(f"CREATE OR REPLACE TABLE {table} AS SELECT id, st_geomfromwkt(concat('POINT (', CAST(id % 360 - 180 AS STRING), ' ', "
                  "CAST(id % 170 - 85 AS STRING), ')'), 4326) AS geometry FROM range(400000)")  # fmt: skip
    out = gpq.volume + "/out/many_rows"
    result = gbx_geoparquet_write(gpq.spark, table, out, mode="overwrite", compression="none", max_records_per_file=150000,
                                  row_group_bytes=1_000_000)  # fmt: skip
    parts = part_files(out)
    assert result["rows"] == 400000 and result["files"] == len(parts) >= 3
    assert not [p for p in Path(out).rglob("*") if p.name.startswith(".gbx_scratch")] and not list(Path(out).glob("_*"))
    assert sum(p.stat().st_size for p in map(Path, parts)) == result["bytes"]
    for p in parts:
        facts = footer_facts(p)
        assert json.loads(facts.kv["geo"])["version"] == "2.0.0" and {c.codec for c in facts.chunks} == {"UNCOMPRESSED"}
    groups = [row_groups(p, "id") for p in parts]
    rec("i22_row_groups_per_part", groups, ok=max(groups) > 1)
    assert max(groups) > 1, groups  # parquet.block.size reached the writer
    assert gbx_geoparquet_read(gpq.spark, out).count() == 400000 == gpq.spark.read.parquet(out).count()


def _validator(version):
    _pip("jsonschema", "referencing")
    import jsonschema
    import referencing
    from referencing.jsonschema import DRAFT7

    schema = json.loads((SCHEMAS / f"geoparquet-{version}.schema.json").read_text())
    stub = referencing.Resource.from_contents({"type": "object"}, default_specification=DRAFT7)  # PROJJSON $ref: no network
    return jsonschema.Draft7Validator(schema, registry=referencing.Registry().with_resource(PROJJSON_URL, stub))


def test_the_geo_key_validates_against_the_json_schema_of_its_version(gpq, sources):
    """Item 22: the geo key of a file written on this runtime validates against the 2.0.0 (and 1.1.0) JSON schema."""
    geog = gpq.spark.sql("SELECT 1 AS id, st_geogfromwkt('POINT (1 2)') AS g")
    for version, label, source in (("2.0", "delta", sources["delta"]), ("2.0", "geography", geog),
                                   ("1.1", "delta", sources["delta"])):  # fmt: skip
        out = f"{gpq.volume}/out/schema_{version}_{label}"
        gbx_geoparquet_write(gpq.spark, source, out, version=version, mode="overwrite")
        errors = sorted(_validator(f"{version}.0" if version == "2.0" else "1.1.0").iter_errors(_geo(out)), key=str)
        assert errors == [], (version, label, [e.message for e in errors])


def test_round_trip_through_gbx_read_and_the_databricks_reader(gpq):
    """Item 22: authority SRIDs written together read back through GeoBrix with their types, and (the three OGC-coded
    ones) through Databricks' own reader for 2.0, where the evaluator calls the file NATIVE."""
    pt = "POINT (1 2)"
    df = gpq.spark.sql(f"SELECT 1 AS id, st_geomfromwkt('{pt}', 4326) AS g4326, st_geomfromwkt('{pt}', 4269) AS g4269, "
                       f"st_geomfromwkt('{pt}', 4267) AS g4267, st_geomfromwkt('{pt}', 102100) AS g102100")  # fmt: skip
    out = gpq.volume + "/out/four_srids"
    gbx_geoparquet_write(gpq.spark, df, out, mode="overwrite")
    back = gbx_geoparquet_read(gpq.spark, out)
    want = {"g4326": 4326, "g4269": 4269, "g4267": 4267, "g102100": 102100}
    for name, srid in want.items():
        assert simple(back, name) == f"geometry({srid})", name
    assert len({r for r in back.selectExpr(*[f"hex(st_asbinary({n}))" for n in want]).first()}) == 1  # the same point
    assert _geo(out)["columns"]["g102100"]["crs"]["id"] == {"authority": "ESRI", "code": 102100}
    three = gpq.volume + "/out/three_srids"
    gbx_geoparquet_write(gpq.spark, df.drop("g102100"), three, mode="overwrite")
    native = gpq.spark.read.parquet(three)
    for name in ("g4326", "g4269", "g4267"):
        assert simple(native, name) == f"geometry({want[name]})", name
    assert gbx_geoparquet_evaluate(gpq.spark, three).collect()[-1]["message"].startswith("NATIVE: ")


def test_bbox_float_rounds_outward_and_contains_every_geometry(gpq, rec):
    """Item 22: ``bbox_type="float"`` writes FLOAT bounds that contain their geometry although no float32 holds the
    coordinates; the double covering is exact. The record keeps whether Photon ran the write (see ``runtime``)."""
    table = f"{gpq.catalog}.{gpq.schema}.squares"
    gpq.spark.sql(f"CREATE OR REPLACE TABLE {table} AS SELECT id, st_geomfromwkt(format_string('POLYGON ((%.9f %.9f, %.9f %.9f, "
                  "%.9f %.9f, %.9f %.9f))', x, y, x + 0.000123457, y, x + 0.000123457, y + 0.000234561, x, y), 4326) AS geometry "
                  "FROM (SELECT id, rand(7) * 340 - 170 AS x, rand(8) * 160 - 80 AS y FROM range(2000))")  # fmt: skip
    for kind, dtype in (("float", "float"), ("double", "double")):
        out = f"{gpq.volume}/out/squares_{kind}"
        gbx_geoparquet_write(gpq.spark, table, out, mode="overwrite", bbox_type=kind)
        back = gbx_geoparquet_read(gpq.spark, out)
        assert simple(back, "bbox") == f"struct<xmin:{dtype},ymin:{dtype},xmax:{dtype},ymax:{dtype}>"
        conds = " AND ".join(f"CAST(bbox.{k} AS DOUBLE) {'<=' if k.endswith('min') else '>='} st_{k}(geometry)"
                             for k in ("xmin", "ymin", "xmax", "ymax"))  # fmt: skip
        assert back.where(conds).count() == 2000, kind
        tight = " AND ".join(f"CAST(bbox.{k} AS DOUBLE) = st_{k}(geometry)" for k in ("xmin", "ymin", "xmax", "ymax"))
        n_exact = back.where(tight).count()
        assert (n_exact == 2000) if kind == "double" else (n_exact < 2000), (kind, n_exact)
        rec(f"i22_bbox_{kind}_rows_with_exact_bounds", n_exact)


def test_non_planar_geography_4269_is_refused_where_the_runtime_has_no_such_type(gpq):
    """Item 22: GEOMETRY(4269) with spherical edges needs GEOGRAPHY(4269): DBR 19 and environment 6 write it as a
    GEOGRAPHY logical type, DBR 18 refuses it before any write and names the runtime."""
    src = gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/b_geog_epsg_4269_spherical.parquet")  # GEOMETRY(4269), spherical
    out = gpq.volume + "/out/geog_4269"
    if gpq.caps.geography_ok(4269):
        gbx_geoparquet_write(gpq.spark, src, out, mode="overwrite")
        assert logical_types(out)["g"][0] == "GEOGRAPHY"
        assert simple(gpq.spark.read.parquet(out)) == "geography(4269)"
    else:
        with pytest.raises(GeoParquetError, match=r"GEOGRAPHY\(4269\).*refuses.*Fix:"):
            gbx_geoparquet_write(gpq.spark, src, out, mode="overwrite")
        assert not Path(out).exists() or not part_files(out)


def test_edges_round_trip(gpq):
    """R8: VINCENTY edges survive a table and the writer; Spark reads the patched file."""
    table = f"{gpq.catalog}.{gpq.schema}.vincenty"
    df = gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/b_geog_vincenty.parquet")
    assert df.schema["g"].metadata["geoparquet"]["edges"] == "vincenty"
    df.write.mode("overwrite").saveAsTable(table)
    out = gpq.volume + "/out/vincenty"
    gbx_geoparquet_write(gpq.spark, table, out, mode="overwrite")
    kind, _, alg = logical_types(out)["g"]
    assert (kind, alg) == ("GEOGRAPHY", 1)
    assert gpq.spark.read.parquet(out).count() == 4
    back = gbx_geoparquet_read(gpq.spark, out)
    assert back.schema["g"].metadata["geoparquet"]["edges"] == "vincenty"


def test_srid0_text_round_trips(gpq, rec):
    """Item 22 and Review Focus 5: an SRID-0 column with CRS text writes the inline PROJJSON in the logical crs and the
    geo crs. Measured on DBR 18, DBR 19 and Serverless environment 6: Databricks' own reader opens such a file as
    GEOMETRY(0) with no error and no CRS; GeoBrix reads it and restores the text."""
    table = f"{gpq.catalog}.{gpq.schema}.lcc"
    with pytest.warns(RuntimeWarning):
        src = gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/extra/gpq20_lcc.parquet")
    text = src.select("g_srid_proj").first()[0]
    save_table(src, table, rec)
    out = gpq.volume + "/out/lcc"
    result = gbx_geoparquet_write(gpq.spark, table, out, mode="overwrite")
    kind, logical_crs, _ = logical_types(out)["g"]
    geo_crs = _geo(out)["columns"]["g"]["crs"]
    assert kind == "GEOMETRY" and json.loads(logical_crs) == geo_crs and geo_crs["type"] == "ProjectedCRS"
    assert crs_equal(json.dumps(geo_crs), text)
    assert any("opens it as GEOMETRY(0), without the CRS" in n for n in result["notes"])
    native = gpq.spark.read.parquet(out)
    rec("i22_spark_alone_on_srid0_projjson", simple(native))
    assert simple(native) == "geometry(0)"  # no refusal, and the CRS is not in the type
    with pytest.warns(RuntimeWarning):
        back = gbx_geoparquet_read(gpq.spark, out)
    assert json.loads(back.select("g_srid_proj").first()[0]) == geo_crs and simple(back) == "geometry(0)"


def test_geo_key_with_pyarrow_and_duckdb(gpq, sources, rec):
    """R13: pyarrow and DuckDB read the geo key and the rows of a file this runtime wrote. A 1.1 file has no logical
    type, so both must read it. A 2.0 file has the GEOMETRY logical type: an older pyarrow refuses it ("Thrift
    LogicalType that is not recognized"), so that outcome is recorded with the library versions, not asserted."""
    from _helpers import first_line

    _pip("duckdb")
    import duckdb
    import pyarrow
    import pyarrow.parquet as pq

    outcome = {"pyarrow": pyarrow.__version__, "duckdb": duckdb.__version__}
    for version in ("1.1", "2.0"):
        out = f"{gpq.volume}/out/r13_{version}"
        gbx_geoparquet_write(gpq.spark, sources["delta"], out, version=version, mode="overwrite")
        part = first_part(out)
        for name, read in (("pyarrow_geo_key", lambda: json.loads(pq.read_metadata(part).metadata[b"geo"])["version"]),
                           ("pyarrow_rows", lambda: pq.read_table(part).num_rows),
                           ("duckdb_rows", lambda: duckdb.sql(f"SELECT count(*) FROM read_parquet('{part}')").limit(1).fetchall()[0][0])):  # fmt: skip
            try:
                outcome[f"{version}_{name}"] = read()
            except Exception as e:  # a reader that refuses the file is the measurement
                outcome[f"{version}_{name}"] = f"{type(e).__name__}: {first_line(e)}"
    rec("r13_pyarrow_duckdb", outcome, ok=outcome["1.1_pyarrow_rows"] == 2 and outcome["1.1_duckdb_rows"] == 2)
    assert outcome["1.1_pyarrow_geo_key"] == "1.1.0" and outcome["1.1_pyarrow_rows"] == 2 and outcome["1.1_duckdb_rows"] == 2, outcome


def test_geometry_any_is_refused_before_any_write(gpq):
    df = gpq.spark.sql("SELECT st_geomfromwkt('POINT (1 2)', 4326) AS g UNION ALL SELECT st_geomfromwkt('POINT (1 2)', 3857) AS g")
    out = gpq.volume + "/out/any"
    with pytest.raises(GeoParquetError, match=r"GEOMETRY\(ANY\).*Fix:"):
        gbx_geoparquet_write(gpq.spark, df, out)
    assert not Path(out).exists()


def test_arcgis_profile_writes_planar_4326_from_geography_and_from_another_srid(gpq):
    """Item 23 (the part an agent can run): the profile writes a GEOGRAPHY column as planar GEOMETRY(4326) and moves a
    27700 column to 4326 with st_transform; the evaluator finds nothing left to fix. Opening the file in ArcGIS is a
    hand-off."""
    cases = {
        "geography": ("SELECT st_geogfromwkt('POINT (-0.1276 51.5072)') AS g", 4326, "written as planar GEOMETRY(4326)"),
        "srid_27700": ("SELECT st_geomfromwkt('POINT (530000 180000)', 27700) AS g", 4326, "transformed from SRID 27700 to 4326"),
        "srid_102100": ("SELECT st_geomfromwkt('POINT (-14204 6711500)', 102100) AS g", 4326, "transformed from SRID 102100 to 4326"),
    }  # fmt: skip
    for label, (sql, srid, note) in cases.items():
        out = f"{gpq.volume}/out/arcgis_{label}"
        result = gbx_geoparquet_write(gpq.spark, gpq.spark.sql(sql), out, profile="arcgis", mode="overwrite")
        assert result["version"] == "1.1.0" and any(note in n for n in result["notes"]), (label, result["notes"])
        back = gbx_geoparquet_read(gpq.spark, out)
        assert simple(back, "g") == f"geometry({srid})" and "bbox" not in back.columns
        rows = gbx_geoparquet_evaluate(gpq.spark, out, target="arcgis").collect()
        assert not [r for r in rows if r["check"].startswith("arcgis_")], (label, [r["message"] for r in rows])
    back = gbx_geoparquet_read(gpq.spark, gpq.volume + "/out/arcgis_srid_27700")
    moved = [bytes(r[0]) for r in back.selectExpr("st_asbinary(g)").collect()]
    close_to(moved, [mover(27700, 4326)(shapely.from_wkt("POINT (530000 180000)"))], atol=1e-4)


def test_writer_refuses_every_cloud_scheme_and_names_the_volume(gpq, sources):
    """Item 26: the writer runs on Python workers with no storage credentials: s3://, s3a://, abfss:// and gs:// are
    refused with the Volume Fix, and nothing is created."""
    for uri in ("s3://bucket/roads", "s3a://bucket/roads", "abfss://c@acct.dfs.core.windows.net/roads", "gs://bucket/roads"):
        with pytest.raises(GeoParquetError, match=r"writes to a Volume path or a local path.*Fix:.*Volumes"):
            gbx_geoparquet_write(gpq.spark, sources["delta"], uri)


def test_reader_refuses_the_s3a_scheme_with_a_fix(gpq):
    """Item 26: pyarrow has no s3a filesystem, so the reader refuses an s3a:// path and says which schemes it reads."""
    with pytest.raises(GeoParquetError, match=r"s3a://bucket/roads.*Fix:"):
        gbx_geoparquet_read(gpq.spark, "s3a://bucket/roads")


def test_reader_on_the_cloud_uri_of_the_volume_is_recorded(gpq, rec):
    """Item 26: does the driver's pyarrow.fs footer read get credentials for a cloud URI (it does not use Unity
    Catalog)? The URI is the storage location of the test Volume. One record per stage: the footer plan (evaluate),
    the schema and the rows (Spark's own read of the same URI), each with the error class and first line when it fails.
    The test asserts nothing about access: the answer is the measurement."""
    from _helpers import condition_of, first_line

    try:
        row = gpq.spark.sql(f"SELECT storage_location FROM {gpq.catalog}.information_schema.volumes "
                            f"WHERE volume_schema = '{gpq.schema}' AND volume_name = 'v'").first()  # fmt: skip
        location = row[0] if row else None
    except Exception as e:
        rec("i26_cloud_uri", {"storage_location": f"unavailable: {type(e).__name__}: {first_line(e)}"}, ok=False)
        pytest.skip("the Volume's storage location cannot be read here")
    if not location:
        rec("i26_cloud_uri", {"storage_location": None}, ok=False)
        pytest.skip("no storage location for a managed Volume here")
    uri = location.rstrip("/") + "/fixtures/b_geom_epsg_27700.parquet"
    stages = {"scheme": uri.split(":")[0]}
    for label, run in (("evaluate", lambda: gbx_geoparquet_evaluate(gpq.spark, uri).collect()[-1]["message"]),
                       ("read_schema", lambda: simple(gbx_geoparquet_read(gpq.spark, uri))),
                       ("read_rows", lambda: gbx_geoparquet_read(gpq.spark, uri).count())):  # fmt: skip
        try:
            stages[label] = {"ok": True, "value": run()}
        except Exception as e:  # the failure is the measurement
            stages[label] = {"ok": False, "class": type(e).__name__, "condition": condition_of(e), "line": first_line(e)}
    rec("i26_cloud_uri", stages, ok=stages["read_schema"]["ok"])


def test_vector_gbx_wkb_frame_is_a_writer_source(gpq):
    """Item 26: a real ``gpkg_gbx`` read gives ``geom`` WKB (the GeoPackage layer's geometry column, ``geom_0`` only
    where the layer names none) and ``geom_srid``; the writer takes that frame as it is."""
    import databricks.labs.gbx as gbx

    gbx.register(gpq.spark)
    gpkg = gpq.volume + "/out/frame.gpkg"
    gpq.spark.sql("SELECT 1 AS id, st_asbinary(st_geomfromwkt('POINT (530000 180000)', 27700)) AS geom_0, '27700' AS geom_0_srid, "
                  "CAST(NULL AS STRING) AS geom_0_srid_proj").write.format("gpkg_gbx").mode("overwrite").save(gpkg)  # fmt: skip
    frame = gpq.spark.read.format("gpkg_gbx").load(gpkg)
    assert {"geom", "geom_srid"} <= set(frame.columns)  # the reader names the column after the layer's geometry column
    out = gpq.volume + "/out/from_gpkg_frame"
    result = gbx_geoparquet_write(gpq.spark, frame, out, mode="overwrite")
    assert result["rows"] == 1
    assert simple(gbx_geoparquet_read(gpq.spark, out), "geom") == "geometry(27700)"


def test_vector_writers_take_projjson_from_the_reader(gpq, rec):
    """R9, item 13: ``gpkg_gbx`` and ``geojson_gbx`` take a reader output whose ``g_srid_proj`` holds PROJJSON. A 27700
    PROJJSON beside SRID 0 comes back as 27700; the custom LCC CRS is written, and the record keeps what a reader sees."""
    import databricks.labs.gbx as gbx

    gbx.register(gpq.spark)
    with pytest.warns(RuntimeWarning):
        lcc = gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/extra/gpq20_lcc.parquet").where("g IS NOT NULL")
    cases = {
        "projjson_27700_srid0": gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/b_geom_projjson_27700_id.parquet").selectExpr(
            "id", "st_asbinary(g) AS geom_0", "'0' AS geom_0_srid", "g_srid_proj AS geom_0_srid_proj"),
        "projjson_27700_srid": gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/b_geom_projjson_27700_id.parquet").selectExpr(
            "id", "st_asbinary(g) AS geom_0", "CAST(st_srid(g) AS STRING) AS geom_0_srid", "g_srid_proj AS geom_0_srid_proj"),
        "lcc_srid0": lcc.selectExpr("id", "st_asbinary(g) AS geom_0", "'0' AS geom_0_srid", "g_srid_proj AS geom_0_srid_proj"),
    }  # fmt: skip
    for label, frame in cases.items():
        n = frame.where("geom_0 IS NOT NULL").count()
        gpkg = f"{gpq.volume}/out/r9_{label}.gpkg"
        frame.where("geom_0 IS NOT NULL").write.format("gpkg_gbx").mode("overwrite").save(gpkg)
        back = gpq.spark.read.format("gpkg_gbx").load(gpkg)
        srid_col = next(c for c in back.columns if c.endswith("_srid"))  # geom_srid: the layer names its geometry column
        seen = {r[0] for r in back.select(back[srid_col].cast("string")).collect()}
        rec(f"r9_gpkg_{label}", {"rows": back.count(), "srid_seen": sorted(seen)})
        assert back.count() == n, label
        if label.startswith("projjson_27700"):
            assert seen == {"27700"}, (label, seen)
        geojson = f"{gpq.volume}/out/r9_{label}.geojson"
        frame.where("geom_0 IS NOT NULL").write.format("geojson_gbx").mode("overwrite").save(geojson)
        assert gpq.spark.read.format("geojson_gbx").load(geojson).count() == n, label
