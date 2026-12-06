"""GeoParquet end to end on Databricks: Auto Loader streams (planned types, a file in another CRS, checkpoint restart,
UDFs inside a stream) and the measurements that settle what the docs may say about Delta, Iceberg and Lakeflow.
"""

import base64
import glob
import json
import shutil
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
from _gpq_files import close_to  # noqa: E402
from _helpers import condition_of, first_line, simple, wkb_rows  # noqa: E402

from databricks.labs.gbx.geoparquet import GeoParquetError, gbx_geoparquet_evaluate, gbx_geoparquet_read  # noqa: E402

WHEEL_DIR = "/Volumes/geospatial_docs/geobrix/sample-data/geobrix/0.6.1-gpq"


def _run_stream(spark, landing, chk, table, after_plan=None, **options):
    """Plan the stream, then call ``after_plan`` (a file lands after the plan, before the query starts), then run it."""
    sdf = gbx_geoparquet_read(spark, landing, stream=True, schema_location=chk + "/schema", **options)
    if after_plan is not None:
        after_plan()
    sdf.writeStream.option("checkpointLocation", chk).trigger(availableNow=True).toTable(table).awaitTermination()


def _copy(files, folder):
    Path(folder).mkdir(parents=True, exist_ok=True)
    for src, name in files:
        shutil.copyfile(src, f"{folder}/{name}")


def test_stream_planned_types_crs_drift_and_checkpoint_restart(gpq, rec):
    """Items 21, R4: a real Auto Loader stream over a folder. The first run plans GEOMETRY(27700) and loads 12 rows.
    A run with nothing new adds nothing (the checkpoint). A file in EPSG:3857 that lands after the stream is planned is
    stamped with the planned SRID, silently (documented), and the evaluator on the landing folder is what catches it.
    A stream planned over a folder that already holds both CRSs is refused instead (the batch rule)."""
    landing, chk = gpq.volume + "/landing/roads", gpq.volume + "/chk/drift"
    table = f"{gpq.catalog}.{gpq.schema}.roads_drift"
    _copy([(p, p.name) for p in sorted(Path(gpq.volume + "/raw/roads_epsg").glob("*.parquet"))], landing)
    _run_stream(gpq.spark, landing, chk, table)
    t = gpq.spark.table(table)
    assert t.count() == 12 and simple(t) == "geometry(27700)" and t.schema["g"].metadata["geoparquet"]["encoding"] == "WKB"
    _run_stream(gpq.spark, landing, chk, table)  # restart from the checkpoint: no file is new
    assert gpq.spark.table(table).count() == 12
    # The plan reads the footers of the files present when the stream is built and refuses a folder whose footers
    # disagree, so the 3857 file must land after the plan: a later file is what R4 is about.
    def drift():
        shutil.copyfile(gpq.fixtures + "/folders/two_crs/b.parquet", f"{landing}/zz_3857.parquet")

    _run_stream(gpq.spark, landing, chk, table, after_plan=drift)  # R4: the 3857 file is read as 27700
    t = gpq.spark.table(table)
    assert t.count() == 13 and simple(t) == "geometry(27700)"
    stamped = t.where("g IS NOT NULL AND st_xmin(g) < 0").selectExpr("st_srid(g)", "st_xmin(g)").collect()  # the 3857 row
    rec("r4_drift_srid_stamped", [tuple(r) for r in stamped])
    assert [r[0] for r in stamped] == [27700] and stamped[0][1] == pytest.approx(-14204)
    verdict = gbx_geoparquet_evaluate(gpq.spark, landing).collect()[-1]
    assert verdict["message"].startswith("FAIL: ") and "2 CRSs" in verdict["message"] and verdict["fix"]
    with pytest.raises(GeoParquetError, match=r"2 CRSs.*Fix:"):  # a stream started now plans over both files
        gbx_geoparquet_read(gpq.spark, landing, stream=True, schema_location=chk + "/schema_again")


def test_streams_run_both_python_udfs(gpq, built):
    """Item 11: the GeoArrow decode UDF and the transform UDF (to_crs from a custom CRS) register and run inside a
    stream, and a second stream in the same session reuses their names."""
    for run in (1, 2):
        landing, chk = f"{gpq.volume}/landing/geoarrow_{run}", f"{gpq.volume}/chk/geoarrow_{run}"
        table = f"{gpq.catalog}.{gpq.schema}.geoarrow_stream_{run}"
        _copy([(built.files["geoarrow_lcc_polygon"], "p.parquet")], landing)
        _run_stream(gpq.spark, landing, chk, table, to_crs=4326)
        t = gpq.spark.table(table)
        assert simple(t) == "geometry(4326)" and t.count() == 4
        close_to(wkb_rows(t), built.truth["geoarrow_lcc_polygon"], atol=1e-7)


def test_stream_with_to_crs_through_st_transform(gpq):
    """Item 21: a stream that transforms with the product's st_transform (a 27700 source to 4326)."""
    landing, chk = gpq.volume + "/landing/to4326", gpq.volume + "/chk/to4326"
    table = f"{gpq.catalog}.{gpq.schema}.roads_4326_stream"
    _copy([(p, p.name) for p in sorted(Path(gpq.volume + "/raw/roads_epsg").glob("*.parquet"))], landing)
    _run_stream(gpq.spark, landing, chk, table, to_crs=4326)
    t = gpq.spark.table(table)
    assert simple(t) == "geometry(4326)" and t.count() == 12
    outside = t.where("g IS NOT NULL AND (st_xmin(g) < -1 OR st_xmax(g) > 1 OR st_ymin(g) < 50 OR st_ymax(g) > 53)").count()
    assert outside == 0 and t.where("g IS NOT NULL").count() > 0  # every road lies in Greater London


# ---- the docs hedges (item 24) ---------------------------------------------------------------------------------
def test_delta_keeps_min_max_statistics_for_a_geometry_column(gpq, rec):
    """Item 24: does Delta collect min / max statistics on a GEOMETRY column (file skipping by geometry)? The Delta
    log of a path-based table says: the record keeps the stat columns of each added file."""
    path = gpq.volume + "/delta/stats_probe"
    gpq.spark.sql("SELECT id, floor(id / 500) AS tile, st_geomfromwkt(concat('POINT (', CAST(floor(id / 500) * 10 + (id % 500) / 500.0 AS STRING), ' ', "
                  "CAST(floor(id / 500) * 5 AS STRING), ')'), 4326) AS geometry FROM range(2000)").repartition(4, "tile").write.format("delta").mode(
        "overwrite").save(path)  # fmt: skip
    adds = []
    for log in sorted(glob.glob(path + "/_delta_log/*.json")):
        for line in Path(log).read_text().splitlines():
            entry = json.loads(line)
            if "add" in entry and entry["add"].get("stats"):
                adds.append(json.loads(entry["add"]["stats"]))
    assert adds, "no add action with statistics in the Delta log"
    keys = sorted({k for a in adds for k in (a.get("minValues") or {})})
    rec("h24_delta_geometry_stats", {"files": len(adds), "min_value_columns": keys, "geometry_has_min_max": "geometry" in keys},
        ok="geometry" in keys)  # fmt: skip


def test_delta_table_write_beside_a_crs_text_column_is_recorded(gpq, rec):
    """Item 7: a GEOMETRY column with a string column right after it written to a Delta table. DBR 19.17 failed this
    for the reader's own ``g`` + ``g_srid_proj`` output (``ST_DIFFERENT_SRID_VALUES`` from Delta's ``st_envelope_agg``
    statistics, given the string as a geometry). Each variant is recorded with its outcome, to find what the failing
    shape is: the column name, a constant value, or the string next to the geometry. The test asserts nothing: the
    answer is the measurement."""
    base = f"{gpq.catalog}.{gpq.schema}"
    text = "'" + json.dumps({"$schema": "https://proj.org/schemas/v0.7/projjson.schema.json", "type": "ProjectedCRS"}) + "'"
    point = "st_geomfromwkt('POINT (1 2)', 27700)"
    variants = {
        "literal_named_g_srid_proj": f"SELECT id, {point} AS g, {text} AS g_srid_proj FROM range(3)",
        "literal_named_other": f"SELECT id, {point} AS g, {text} AS crs_text FROM range(3)",
        "column_named_g_srid_proj": f"SELECT id, {point} AS g, concat({text}, CAST(id AS STRING)) AS g_srid_proj FROM range(3)",
        "string_before_geometry": f"SELECT id, {text} AS g_srid_proj, {point} AS g FROM range(3)",
        "short_literal_named_g_srid_proj": f"SELECT id, {point} AS g, 'EPSG:27700' AS g_srid_proj FROM range(3)",
        "no_string": f"SELECT id, {point} AS g FROM range(3)",
    }  # fmt: skip
    outcome = {}
    for label, sql in variants.items():
        try:
            gpq.spark.sql(sql).write.mode("overwrite").saveAsTable(f"{base}.probe_{label}")
            outcome[label] = "ok"
        except Exception as e:  # the failure is the measurement
            outcome[label] = "ST_DIFFERENT_SRID_VALUES" if "ST_DIFFERENT_SRID_VALUES" in str(e) else first_line(e)
    rec("r_delta_write_string_beside_geometry", outcome, ok=all(v == "ok" for v in outcome.values()))


def test_iceberg_cluster_by_and_the_serving_table_details(gpq, rec):
    """Item 24: ``USING ICEBERG ... CLUSTER BY (cell)`` and the clustering and nullability a Delta serving table reports
    (DESCRIBE DETAIL, on this runtime). Each is recorded with its error when it fails; the doc tests assert the same
    statements on the runtimes the docs name."""
    spark, base = gpq.spark, f"{gpq.catalog}.{gpq.schema}"
    try:
        spark.sql(f"CREATE OR REPLACE TABLE {base}.hedge_ice (id BIGINT, cell BIGINT, geometry GEOMETRY(4326)) "
                  "USING ICEBERG CLUSTER BY (cell) TBLPROPERTIES ('format-version' = '3')")  # fmt: skip
        spark.sql(f"INSERT INTO {base}.hedge_ice SELECT 1, 7, st_geomfromwkt('POINT (-0.12 51.5)', 4326)")
        rec("h24_iceberg_cluster_by", {"ok": True, "rows": spark.table(f"{base}.hedge_ice").count()})
    except Exception as e:
        rec("h24_iceberg_cluster_by", {"ok": False, "class": type(e).__name__, "condition": condition_of(e), "line": first_line(e)}, ok=False)
    spark.sql(f"CREATE OR REPLACE TABLE {base}.hedge_delta (id BIGINT NOT NULL, cell BIGINT NOT NULL, geometry GEOMETRY(4326)) CLUSTER BY (cell)")
    detail = spark.sql(f"DESCRIBE DETAIL {base}.hedge_delta").first()
    nullable = {f.name: f.nullable for f in spark.table(f"{base}.hedge_delta").schema.fields}
    rec("h24_delta_clustering_detail", {"clusteringColumns": list(detail.clusteringColumns), "nullable": nullable},
        ok=list(detail.clusteringColumns) == ["cell"] and nullable["id"] is False and nullable["cell"] is False)


@pytest.mark.pipeline
@pytest.mark.slow
def test_a_pipeline_table_can_return_the_stream_read(gpq, rec):
    """Item 24: a Lakeflow pipeline table whose function returns ``gbx_geoparquet_read(stream=True)`` runs to COMPLETED
    on Serverless and fills a table of GEOMETRY(27700). The test makes the pipeline, runs one update and deletes the
    pipeline in ``finally`` (its tables go with it). Run it alone: ``--markers pipeline``, Serverless environment 6."""
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.workspace import ImportFormat, Language

    wheel = _wheel_path()
    if wheel is None:
        rec("h24_pipeline", {"skipped": "no geobrix wheel path found"}, ok=False)
        pytest.skip("cannot tell which wheel the pipeline should install")
    w = WorkspaceClient()
    landing = gpq.volume + "/landing/pipeline"
    _copy([(p, p.name) for p in sorted(Path(gpq.volume + "/raw/roads_epsg").glob("*.parquet"))], landing)
    me = w.current_user.me().user_name
    notebook = f"/Users/{me}/jobs/geobrix/gpq-pipeline/{gpq.schema}/roads_stream"
    source = (
        "try:\n    from pyspark import pipelines as dp\nexcept ImportError:\n    import dlt as dp\n"
        "from databricks.labs.gbx.geoparquet import gbx_geoparquet_read\n\n\n"
        f"@dp.table(name='roads_stream')\ndef roads_stream():\n    return gbx_geoparquet_read(spark, {landing!r}, stream=True, "
        f"schema_location={gpq.volume + '/chk/pipeline_schema'!r})\n"
    )
    w.workspace.mkdirs(notebook.rsplit("/", 1)[0])
    w.workspace.import_(path=notebook, content=base64.b64encode(source.encode()).decode(), format=ImportFormat.SOURCE,
                        language=Language.PYTHON, overwrite=True)  # fmt: skip
    body = {"name": f"gpq-e2e-{gpq.schema}", "catalog": gpq.catalog, "schema": gpq.schema, "serverless": True, "continuous": False,
            "development": True, "libraries": [{"notebook": {"path": notebook}}], "environment": {"dependencies": [wheel]}}  # fmt: skip
    pipeline_id = w.api_client.do("POST", "/api/2.0/pipelines", body=body)["pipeline_id"]
    try:
        update_id = w.api_client.do("POST", f"/api/2.0/pipelines/{pipeline_id}/updates", body={"full_refresh": False})["update_id"]
        state, deadline = "", time.time() + 25 * 60
        while time.time() < deadline:
            state = w.api_client.do("GET", f"/api/2.0/pipelines/{pipeline_id}/updates/{update_id}")["update"]["state"]
            if state in ("COMPLETED", "FAILED", "CANCELED"):
                break
            time.sleep(20)
        events = w.api_client.do("GET", f"/api/2.0/pipelines/{pipeline_id}/events", query={"max_results": 25}).get("events", [])
        errors = [e.get("message", "") for e in events if e.get("level") == "ERROR"][:3]
        # the cause sits in each error event's exceptions: keep the class and the first lines of each message
        causes = [
            f"{x.get('class_name', '')}: {(x.get('message') or '')[:600]}"
            for e in events
            if e.get("level") == "ERROR"
            for x in (e.get("error") or {}).get("exceptions", [])
        ][:6]
        table = f"{gpq.catalog}.{gpq.schema}.roads_stream"
        ok = state == "COMPLETED"
        rows = gpq.spark.table(table).count() if ok else None
        rec("h24_pipeline", {"state": state, "rows": rows, "errors": errors, "causes": causes,
                             "type": simple(gpq.spark.table(table)) if ok else None}, ok=ok and rows == 12)  # fmt: skip
        assert state == "COMPLETED", (state, errors, causes)
        assert rows == 12 and simple(gpq.spark.table(table)) == "geometry(27700)"
    finally:
        w.api_client.do("DELETE", f"/api/2.0/pipelines/{pipeline_id}")
        w.workspace.delete(notebook.rsplit("/", 1)[0], recursive=True)  # the folder this test made, nothing else


def _wheel_path():
    """The Volume path the running geobrix wheel was installed from (pip's direct_url.json), else the staged env6 wheel."""
    import importlib.metadata as md

    try:
        raw = md.distribution("geobrix").read_text("direct_url.json")
        url = json.loads(raw).get("url", "") if raw else ""
        if url.startswith("file://") and url.endswith(".whl"):
            # pip records a percent-encoded file URL ("+env6" as "%2Benv6"); the pipeline needs the plain path
            from urllib.parse import unquote

            return unquote(url[len("file://"):])
    except md.PackageNotFoundError:
        pass
    found = sorted(glob.glob(f"{WHEEL_DIR}/env6/*.whl"))
    return found[-1] if found else None
